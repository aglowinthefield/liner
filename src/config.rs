use std::env;

fn var(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

/// A variable that turns something on. Blank counts as unset, because Compose passes an unset
/// variable on as an empty string.
fn optional(name: &str) -> Option<String> {
    not_blank(env::var(name).ok())
}

fn not_blank(value: Option<String>) -> Option<String> {
    value.filter(|v| !v.trim().is_empty())
}

fn parse<T: std::str::FromStr>(name: &str, default: T) -> T {
    parsed(env::var(name).ok(), default)
}

fn parsed<T: std::str::FromStr>(value: Option<String>, default: T) -> T {
    value.and_then(|v| v.parse().ok()).unwrap_or(default)
}

const LLM_DAILY_ARTIST_CAP: u32 = 20;

pub struct Config {
    pub port: u16,
    pub database_url: String,
    pub redis_url: String,
    pub musicbrainz_api_url: String,
    pub admin_token: Option<String>,
    pub trust_proxy: bool,
    pub rate_limit_anon_per_min: u32,
    pub rate_limit_key_per_min: u32,
    pub lastfm_api_key: Option<String>,
    pub fanart_api_key: Option<String>,
    pub llm_base_url: String,
    pub llm_api_key: Option<String>,
    pub llm_model: String,
    pub llm_daily_artist_cap: u32,
    pub enrich_interval_ms: u64,
    pub api_metrics_port: u16,
    pub worker_metrics_port: u16,
}

impl Config {
    pub fn from_env() -> Self {
        Self {
            port: parse("PORT", 3002),
            database_url: var(
                "DATABASE_URL",
                "postgres://liner:liner@localhost:5433/liner",
            ),
            redis_url: var("REDIS_URL", "redis://localhost:6380"),
            musicbrainz_api_url: var("MUSICBRAINZ_API_URL", "https://mb.halfnotes.club"),
            admin_token: env::var("ADMIN_TOKEN").ok(),
            trust_proxy: parse("TRUST_PROXY", true),
            rate_limit_anon_per_min: parse("RATE_LIMIT_ANON_PER_MIN", 60),
            rate_limit_key_per_min: parse("RATE_LIMIT_KEY_PER_MIN", 1200),
            lastfm_api_key: optional("LASTFM_API_KEY"),
            fanart_api_key: optional("FANART_API_KEY"),
            llm_base_url: var("LLM_BASE_URL", "https://api.openai.com/v1"),
            llm_api_key: optional("LLM_API_KEY"),
            llm_model: var("LLM_MODEL", "gpt-6.1-sol"),
            llm_daily_artist_cap: parse("LLM_DAILY_ARTIST_CAP", LLM_DAILY_ARTIST_CAP),
            enrich_interval_ms: parse("ENRICH_JOB_INTERVAL_MS", 1000),
            api_metrics_port: parse("API_METRICS_PORT", 9091),
            worker_metrics_port: parse("WORKER_METRICS_PORT", 9090),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_blank_key_counts_as_unset() {
        assert_eq!(not_blank(None), None);
        assert_eq!(not_blank(Some(" ".into())), None);
        assert_eq!(not_blank(Some("key".into())), Some("key".into()));
    }

    #[test]
    fn the_llm_ranks_20_artists_a_day_by_default() {
        assert_eq!(parsed(None, LLM_DAILY_ARTIST_CAP), 20);
        assert_eq!(parsed(Some("50".into()), LLM_DAILY_ARTIST_CAP), 50);
    }
}
