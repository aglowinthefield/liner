-- How many artists the LLM ranked on each UTC day, to enforce LLM_DAILY_ARTIST_CAP.
CREATE TABLE llm_daily_usage (
    day DATE PRIMARY KEY,
    artists INT NOT NULL
);
