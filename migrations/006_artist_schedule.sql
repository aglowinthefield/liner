-- When an artist may be worked on again. Unlike jobs, these rows are never pruned.
CREATE TABLE artist_schedule (
    kind TEXT NOT NULL,
    mbid UUID NOT NULL,
    -- When a job last finished. NULL until the first one does.
    finished_at TIMESTAMPTZ,
    -- From when a request may have the sources asked again.
    next_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Set while the candidates have changed since the last ranking: from when the LLM may
    -- rank them. Only for `similar`, like `rank_requested`.
    rank_at TIMESTAMPTZ,
    -- A caller with an API key asked for the artist. Only then may a job use the LLM.
    rank_requested BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (kind, mbid)
);

-- Last.fm can send tags without a bio, so they need a time of their own.
ALTER TABLE artist_tags ADD COLUMN fetched_at TIMESTAMPTZ NOT NULL DEFAULT now();
UPDATE artist_tags t SET fetched_at = b.fetched_at
FROM artist_bios b WHERE b.mbid = t.mbid AND b.source = t.source;

INSERT INTO artist_schedule (kind, mbid, finished_at, next_at)
SELECT kind, mbid, max(updated_at), max(updated_at) + interval '30 days'
FROM jobs WHERE kind = 'enrich' AND status = 'done' GROUP BY kind, mbid;

INSERT INTO artist_schedule (kind, mbid, finished_at, next_at, rank_at)
SELECT 'similar', mbid, max(at), max(at) + interval '7 days',
       CASE WHEN bool_or(candidate) AND NOT bool_or(ranked) THEN now() END
FROM (
    SELECT mbid, updated_at AS at, false AS candidate, false AS ranked
    FROM jobs WHERE kind = 'similar' AND status = 'done'
    UNION ALL
    SELECT from_mbid, fetched_at, true, false FROM similar_candidates
    UNION ALL
    SELECT from_mbid, generated_at, false, true FROM similar_edges
) known
GROUP BY mbid;

-- The jobs that are waiting must ask the sources.
UPDATE artist_schedule s SET next_at = now()
FROM jobs j
WHERE j.kind = s.kind AND j.mbid = s.mbid AND j.status IN ('pending', 'running');
