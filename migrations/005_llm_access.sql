-- Set when a caller with an API key asked for the artist. Only then may the job use the LLM.
ALTER TABLE jobs ADD COLUMN rank_requested BOOLEAN NOT NULL DEFAULT false;

-- How many artists the LLM ranked on each UTC day, to enforce LLM_DAILY_ARTIST_CAP.
CREATE TABLE llm_daily_usage (
    day DATE PRIMARY KEY,
    artists INT NOT NULL
);
