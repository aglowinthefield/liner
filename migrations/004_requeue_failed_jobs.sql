-- Old errors quote request URLs and answers from outside services, which can hold API keys.
UPDATE jobs SET last_error = NULL WHERE last_error IS NOT NULL;

-- One failing source used to fail the whole job. Run those jobs again.
WITH failed AS (
    DELETE FROM jobs WHERE status = 'failed' RETURNING kind, mbid
)
INSERT INTO jobs (kind, mbid) SELECT DISTINCT kind, mbid FROM failed
ON CONFLICT (kind, mbid) WHERE status IN ('pending', 'running') DO NOTHING;
