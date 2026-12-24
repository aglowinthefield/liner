//! Last.fm artist bios, tags, and similar artists, looked up by MusicBrainz ID.

use anyhow::Result;
use reqwest::{StatusCode, Url};
use serde::Deserialize;
use uuid::Uuid;

use super::{Attribution, Gate, RateLimited, Refused};

pub const LICENSE: &str = "CC BY-SA 3.0";

const ARTIST_NOT_FOUND: i64 = 6;
const RATE_LIMIT_EXCEEDED: i64 = 29;
/// Authentication failed, invalid key, suspended key, and Pro subscription required.
const REFUSALS: [i64; 4] = [4, 10, 26, 33];

#[derive(Clone)]
pub struct Lastfm {
    client: reqwest::Client,
    base_url: String,
    api_key: String,
    // Last.fm can refuse a key for one method and accept it for another.
    info_gate: Gate,
    similar_gate: Gate,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ArtistInfo {
    pub url: String,
    /// Plain text, without Last.fm's trailing "Read more" link.
    pub summary: String,
    pub tags: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SimilarArtist {
    pub mbid: Uuid,
    pub name: String,
    /// 0.0 to 1.0.
    pub score: f64,
}

#[derive(Deserialize)]
struct InfoResponse {
    artist: Option<InfoArtist>,
}

#[derive(Deserialize)]
struct InfoArtist {
    url: Option<String>,
    bio: Option<Bio>,
    tags: Option<Tags>,
}

#[derive(Deserialize)]
struct Bio {
    #[serde(default)]
    summary: String,
}

#[derive(Deserialize)]
struct Tags {
    #[serde(default)]
    tag: Vec<Tag>,
}

#[derive(Deserialize)]
struct Tag {
    name: String,
}

#[derive(Deserialize)]
struct SimilarResponse {
    similarartists: Option<SimilarArtists>,
}

#[derive(Deserialize)]
struct SimilarArtists {
    #[serde(default)]
    artist: Vec<SimilarEntry>,
}

#[derive(Deserialize)]
struct SimilarEntry {
    name: String,
    #[serde(default)]
    mbid: String,
    /// Last.fm sends this as a string, for example "0.78".
    #[serde(default, rename = "match")]
    score: serde_json::Value,
}

/// Removes HTML tags and everything from the first link on (Last.fm ends bios with a
/// "Read more on Last.fm" link), then decodes the few entities Last.fm uses.
pub fn clean_summary(html: &str) -> String {
    let cut = html.find("<a ").unwrap_or(html.len());
    let mut out = String::new();
    let mut in_tag = false;
    for c in html[..cut].chars() {
        match c {
            '<' => in_tag = true,
            '>' if in_tag => in_tag = false,
            _ if !in_tag => out.push(c),
            _ => {}
        }
    }
    out.replace("&amp;", "&")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .trim()
        .to_string()
}

/// The credit Last.fm's terms ask for wherever its data appears. Links to `url`, or to the
/// page for the artist's name when liner has not stored one.
pub fn attribution(artist_name: &str, url: Option<String>) -> Attribution {
    let url = url.unwrap_or_else(|| {
        let mut page = Url::parse("https://www.last.fm/music").expect("a valid URL");
        if let Ok(mut path) = page.path_segments_mut() {
            path.push(artist_name);
        }
        // Last.fm reads a bare `+` as a space.
        page.as_str().replace('+', "%2B")
    });
    Attribution {
        source: "lastfm".into(),
        name: "Last.fm".into(),
        url,
    }
}

impl Lastfm {
    pub fn new(base_url: &str, api_key: &str) -> Self {
        Self {
            client: super::http_client(4),
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key: api_key.to_string(),
            info_gate: Default::default(),
            similar_gate: Default::default(),
        }
    }

    pub fn production(api_key: &str) -> Self {
        Self::new("https://ws.audioscrobbler.com", api_key)
    }

    async fn call(
        &self,
        method: &str,
        mbid: Uuid,
        extra: &[(&str, &str)],
    ) -> Result<Option<serde_json::Value>> {
        let request = self
            .client
            .get(format!("{}/2.0/", self.base_url))
            .query(&[
                ("method", method),
                ("api_key", &self.api_key),
                ("format", "json"),
                ("mbid", &mbid.to_string()),
            ])
            .query(extra);
        let resp = super::send("lastfm", request).await?;
        let status = resp.status();
        // Last.fm reports "artist not found" as HTTP 404 or as a 200 with an error body.
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let body = super::read_json::<serde_json::Value>(resp).await;
        if let Some((code, message)) = body.as_ref().ok().and_then(error_in) {
            let message = message.replace(&self.api_key, "[key]");
            return match code {
                ARTIST_NOT_FOUND => Ok(None),
                RATE_LIMIT_EXCEEDED => Err(RateLimited {
                    source: "lastfm",
                    retry_after: None,
                }
                .into()),
                _ if REFUSALS.contains(&code)
                    || matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) =>
                {
                    Err(Refused {
                        source: "lastfm",
                        reason: format!("error {code}: {message}"),
                    }
                    .into())
                }
                _ => Err(anyhow::anyhow!("last.fm error {code}: {message}")),
            };
        }
        super::check_status("lastfm", status)?;
        body.map(Some)
    }

    pub async fn artist_info(&self, mbid: Uuid) -> Result<Option<ArtistInfo>> {
        let call = self.call("artist.getinfo", mbid, &[]);
        let Some(body) = self.info_gate.run(call).await? else {
            return Ok(None);
        };
        let Some(artist) = serde_json::from_value::<InfoResponse>(body)?.artist else {
            return Ok(None);
        };
        Ok(Some(ArtistInfo {
            url: artist.url.unwrap_or_default(),
            summary: clean_summary(&artist.bio.map(|b| b.summary).unwrap_or_default()),
            tags: artist
                .tags
                .map(|t| t.tag.into_iter().map(|t| t.name).collect())
                .unwrap_or_default(),
        }))
    }

    pub async fn similar(&self, mbid: Uuid, limit: u32) -> Result<Vec<SimilarArtist>> {
        let limit = limit.to_string();
        let extra = [("limit", limit.as_str())];
        let call = self.call("artist.getsimilar", mbid, &extra);
        let Some(body) = self.similar_gate.run(call).await? else {
            return Ok(vec![]);
        };
        let entries = serde_json::from_value::<SimilarResponse>(body)?
            .similarartists
            .map(|s| s.artist)
            .unwrap_or_default();
        Ok(entries
            .into_iter()
            .filter_map(|e| {
                let mbid = Uuid::parse_str(&e.mbid).ok()?;
                let score = match &e.score {
                    serde_json::Value::String(s) => s.parse().ok()?,
                    serde_json::Value::Number(n) => n.as_f64()?,
                    _ => 0.0,
                };
                Some(SimilarArtist {
                    mbid,
                    name: e.name,
                    score,
                })
            })
            .collect())
    }
}

/// The code and message of an error body.
fn error_in(body: &serde_json::Value) -> Option<(i64, &str)> {
    let code = body.get("error")?.as_i64()?;
    Some((code, body["message"].as_str().unwrap_or("")))
}

#[cfg(test)]
mod tests {
    use super::{attribution, clean_summary};

    #[test]
    fn attribution_links_the_stored_page_or_the_artist_name() {
        let stored = "https://www.last.fm/music/Root+Band".to_string();
        assert_eq!(attribution("Other", Some(stored.clone())).url, stored);
        assert_eq!(
            attribution("AC/DC + Friends", None).url,
            "https://www.last.fm/music/AC%2FDC%20%2B%20Friends"
        );
    }

    #[test]
    fn strips_read_more_link_and_tags() {
        let html = "Nirvana was a <b>band</b> &amp; more. <a href=\"https://www.last.fm/music/Nirvana\">Read more on Last.fm</a>. User-contributed text";
        assert_eq!(clean_summary(html), "Nirvana was a band & more.");
    }
}
