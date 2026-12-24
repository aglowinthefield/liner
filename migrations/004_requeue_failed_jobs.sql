-- Stored errors held request URLs, and their query strings held API keys.
UPDATE jobs SET last_error = regexp_replace(last_error, '\?[^\s)]*', '', 'g')
WHERE last_error LIKE '%://%';

-- One failing source used to fail the whole job. Run those jobs again.
WITH failed AS (
    DELETE FROM jobs WHERE status = 'failed' RETURNING kind, mbid
)
INSERT INTO jobs (kind, mbid) SELECT DISTINCT kind, mbid FROM failed
ON CONFLICT (kind, mbid) WHERE status IN ('pending', 'running') DO NOTHING;
