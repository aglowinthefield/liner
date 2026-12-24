//! Client for an OpenAI-compatible chat completions API that returns JSON matching a schema.

use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{json, Value};
use sqlx::PgPool;

#[derive(Clone)]
pub struct Llm {
    client: reqwest::Client,
    base_url: String,
    api_key: String,
    pub model: String,
    daily_cap: u32,
}

impl Llm {
    pub fn new(base_url: &str, api_key: &str, model: &str, daily_cap: u32) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .build()
            .expect("reqwest client");
        Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key: api_key.to_string(),
            model: model.to_string(),
            daily_cap,
        }
    }

    /// Counts one artist against today's cap. Returns false once the cap is used up.
    pub async fn take_daily_slot(&self, pool: &PgPool) -> bool {
        let taken = sqlx::query(
            "INSERT INTO llm_daily_usage AS used (day, artists)
             SELECT (now() AT TIME ZONE 'utc')::date, 1 WHERE $1 > 0
             ON CONFLICT (day) DO UPDATE SET artists = used.artists + 1 WHERE used.artists < $1",
        )
        .bind(i64::from(self.daily_cap))
        .execute(pool)
        .await;
        match taken {
            Ok(done) => done.rows_affected() == 1,
            // If we can't count, refuse rather than risk unbounded spend.
            Err(e) => {
                tracing::warn!("llm daily cap counter failed: {e}");
                false
            }
        }
    }

    /// Sends a system and user message and returns the reply parsed as JSON matching `schema`.
    pub async fn complete_json(
        &self,
        system: &str,
        user: &str,
        schema_name: &str,
        schema: Value,
    ) -> Result<Value> {
        let body = json!({
            "model": self.model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "response_format": {
                "type": "json_schema",
                "json_schema": {"name": schema_name, "strict": true, "schema": schema},
            },
        });
        let sent = self
            .client
            .post(format!("{}/chat/completions", self.base_url))
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await;
        let resp = match sent {
            Ok(r) => r,
            Err(e) => {
                metrics::counter!("liner_llm_requests_total", "outcome" => "network_error")
                    .increment(1);
                return Err(e.without_url().into());
            }
        };
        let status = resp.status();
        let outcome = if status.is_success() {
            "ok"
        } else if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            "rate_limited"
        } else {
            "error"
        };
        metrics::counter!("liner_llm_requests_total", "outcome" => outcome).increment(1);
        // The body of a 401 can quote part of the key.
        if status == reqwest::StatusCode::UNAUTHORIZED {
            anyhow::bail!("llm returned {status}");
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            let text = text.replace(&self.api_key, "[key]");
            anyhow::bail!(
                "llm returned {status}: {}",
                text.chars().take(300).collect::<String>()
            );
        }
        let reply: Value = resp.json().await.map_err(|e| e.without_url())?;
        let content = reply["choices"][0]["message"]["content"]
            .as_str()
            .context("llm reply has no content")?;
        serde_json::from_str(content).context("llm reply is not valid JSON")
    }
}
