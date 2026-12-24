//! Client for an OpenAI-compatible chat completions API that returns JSON matching a schema.

use std::time::Duration;

use anyhow::Result;
use serde_json::{json, Value};
use sqlx::PgPool;

use crate::sources::{http_error, read_json, unreadable, Described};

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

    /// Counts one artist against today's cap. Returns false once the cap is used up. An error
    /// means the artist was not counted, so don't rank it.
    pub async fn take_daily_slot(&self, pool: &PgPool) -> Result<bool> {
        let taken = sqlx::query(
            "INSERT INTO llm_daily_usage AS used (day, artists)
             SELECT (now() AT TIME ZONE 'utc')::date, 1 WHERE $1 > 0
             ON CONFLICT (day) DO UPDATE SET artists = used.artists + 1 WHERE used.artists < $1",
        )
        .bind(i64::from(self.daily_cap))
        .execute(pool)
        .await?;
        Ok(taken.rows_affected() == 1)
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
                return Err(http_error("llm", &e).into());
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
        // Its body can quote the key or the request, so it is left out.
        if !status.is_success() {
            return Err(Described(format!("llm answered HTTP {status}")).into());
        }
        let reply: Value = read_json("llm", resp).await?;
        let content = reply["choices"][0]["message"]["content"]
            .as_str()
            .ok_or_else(|| unreadable("llm"))?;
        Ok(serde_json::from_str(content).map_err(|_| unreadable("llm"))?)
    }
}
