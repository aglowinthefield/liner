# liner

An open-source music metadata server. liner reads artist, release group, and label data from a MusicBrainz mirror, adds bios and images from other sources, and builds a similar-artists graph with an LLM. See [PLAN.md](PLAN.md) for the design and build order.

Status: the MusicBrainz endpoints, enrichment, the job queue, and the similar-artists graph work.

## Run locally

```bash
docker compose up -d postgres redis
cargo run            # liner serve, on :3002
cargo run -- worker  # background jobs
cargo test
```

Tests use the servers in `DATABASE_URL` and `REDIS_URL`. Each one creates its own database and drops it afterwards, so the user in `DATABASE_URL` must be allowed to create databases.

## Configuration

| Variable | Default |
| --- | --- |
| `PORT` | `3002` |
| `DATABASE_URL` | `postgres://liner:liner@localhost:5433/liner` |
| `REDIS_URL` | `redis://localhost:6380` |
| `MUSICBRAINZ_API_URL` | `https://mb.halfnotes.club` |
| `ADMIN_TOKEN` | unset |
| `TRUST_PROXY` | `true` |
| `RATE_LIMIT_ANON_PER_MIN` | `60` |
| `RATE_LIMIT_KEY_PER_MIN` | `1200` |
| `LASTFM_API_KEY`, `FANART_API_KEY` | unset. Last.fm adds bios, tags and similar artists; fanart.tv adds artist images. Leave a key unset or blank to turn its source off. Data already stored is still served |
| `LLM_API_KEY` | unset. Without a key, `/v1/artist/{mbid}/similar` returns unranked candidates |
| `LLM_BASE_URL`, `LLM_MODEL`, `LLM_DAILY_ARTIST_CAP` | `https://api.openai.com/v1`, `gpt-6.1-sol`, `20`. The cap counts artists per UTC day, in Postgres |
| `ENRICH_JOB_INTERVAL_MS` | `1000`. Least time between two bio and image jobs, to go easy on Wikidata and Wikipedia |
| `API_METRICS_PORT` | `9091`. The API serves `/metrics` here, not on `PORT` |
| `WORKER_METRICS_PORT` | `9090`. The worker serves `/metrics` and `/healthz` here |
| `GIT_COMMIT` | Set in the image by CI. `/healthz` reports it |

## Health

`/healthz` checks Postgres and Redis at most once a second and reports the running commit. It returns `503` when either is down.

## MusicBrainz lookups

liner sends at most 8 lookups at once to the MusicBrainz server from each process, and gives each one 5 seconds, including the wait for a free slot. Identical requests that arrive together share one lookup, and none waits longer than 10 seconds for it. Answers are cached in Redis.

A failed lookup is never cached and never reads as "not found": the endpoint answers `500`. A batch still answers `200`, with `lookup_failed: true` on each album it could not look up, or a `null` name.

## Caching

A complete answer carries `Cache-Control: public, max-age=86400`, so Cloudflare and clients can keep it for a day. Everything else carries `no-store`:

- Errors, `/healthz`, the pages at `/` and `/scalar`, and `POST` requests.
- Any request with an `X-Liner-Key` header, because it can start a ranking.
- Any answer that shows Last.fm data, and similar-artist and graph answers for an artist with any stored Last.fm candidate or ranking, even if `limit` leaves it out. Last.fm caps stored data at 50 MB, and liner can't count or delete copies outside its database.
- Artist, similar-artist, and graph answers while a job runs, a source is missing, a ranking waits, or the sources are due again within a day.
- Graphs deeper than 1, because liner checks only the root artist's jobs.
- Release groups without a cover, because the archive may not have answered.
- Matches that aren't `confident`, because MusicBrainz may add the album.

With `LASTFM_API_KEY` set, most well-known artists have Last.fm tags, so expect their answers to be `no-store`. An artist without Last.fm data can still be kept, and so can labels, searches, release groups with a cover, and confident matches.

Redis keeps the MusicBrainz part of artist answers and confident matches for 7 days, searches for an hour, and other matches, labels, release groups, and names for a day. It never holds bios, rankings, or their status, which come from Postgres on each request.

Cloudflare needs the rules in [`deploy/`](deploy/README.md#cloudflare-rules) to cache anything.

## The job queue

`GET /v1/artist/{mbid}` answers from what is stored and never waits on Wikidata, Wikipedia, Last.fm, or fanart.tv. If nothing recent is stored it queues an `enrich` job and sets `enrichment: "pending"`; the worker fetches the sources and stores bios, tags, and images, and the next request returns them with `enrichment: "complete"`. Similar-artist ranking runs through the same queue.

A source that fails does not hold up the others. The job stores what the other sources returned and counts as done, and the artist is `complete`. `jobs.last_error` says what is missing. The first request after a wait queues another job for the missing source, and the artist stays `complete` meanwhile.

| The source | Worker stops calling it for | Artist asks it again after |
| --- | --- | --- |
| answers `429` | its `Retry-After`: 30 seconds to 15 minutes, 60 seconds by default | 15 minutes |
| refuses the key (`401`, `403`, or a Last.fm key error) | 1 hour, or until the worker restarts | 6 hours |
| fails in another way | no pause | 15 minutes |

An artist has one retry time for all its sources. If one refuses and another fails, the artist asks both again after 15 minutes, and the worker still skips the one that refused until its hour is over.

If no source answers, the job runs again. After a `429` it waits without using an attempt. After other failures it retries twice more with a growing delay, then stays `failed` for an hour. If every source refuses, the job is done. Finished jobs are pruned after a week.

The table `artist_schedule` holds when each artist's sources may be asked again and whether a new ranking is due. It is never pruned and does not depend on Redis. If the LLM fails, is turned off, or reaches its daily cap, the ranking stays due. If it picks none of the candidates, the ranking is done, and answers keep the unranked `candidates`. liner asks the sources for similar artists again after a week, and if one returns other artists than before, a request with an API key can have the artist ranked again.

Logs and `jobs.last_error` hold liner's own short descriptions, such as `lastfm answered HTTP 502`. They never quote a source's answer or a request URL, because both can hold an API key.

Metrics, on the API's `/metrics` (queue gauges) and the worker's (counters):

- `liner_queue_jobs{kind,status}` and `liner_queue_oldest_due_seconds{kind}`
- `liner_jobs_total{kind,outcome}` with outcome `done`, `partial` (done, but a source failed), `retry`, `failed`, or `deferred`, and `liner_job_duration_seconds{kind}`
- `liner_source_requests_total{source,outcome}` and `liner_llm_requests_total{outcome}`

On the Droplet, Grafana Alloy sends these to Grafana Cloud, and `deploy/alerts.yml` holds the alert rules.

## Last.fm's terms

[Last.fm's API terms](https://www.last.fm/api/tos) ask for credit and cap stored data at 50 MB.

- Artist, similar-artist, and graph answers have an `attribution` list. When it names Last.fm, show the name and link it to `url`.
- Answers with Last.fm data are `no-store`, so no cache holds a copy outside that cap.
- Once a minute, the worker drops the oldest Last.fm data if there is more than 25 MB of it. Indexes can double that on disk. Rankings that Last.fm fed count too, so the LLM ranks those artists again when a client with an API key next asks.
- The next request for an artist that lost its data queues a job to fetch it again. If a failed source is waiting for its retry, that happens after the wait.
- Long bios, names, and tag lists are cut before they are stored.

## Migrations

liner applies its migrations at startup, and refuses to start if the database has one it does not know. An image from before migrations 004 to 006 can't start once they have run. To go back to one, restore a dump taken before them. Don't run old and new workers side by side either: an old worker ignores the API key rule and the daily cap, and can store API keys in `jobs.last_error` again.

## Rate limits and API keys

Anonymous clients get `RATE_LIMIT_ANON_PER_MIN` requests per minute per IPv4 address or IPv6 `/64`. Clients that send a valid `X-Liner-Key` header get `RATE_LIMIT_KEY_PER_MIN`, or the key's own limit. Over the limit, liner returns `429` with `Retry-After`.

`/v1/match/batch` and `/v1/entities/names` count one request per item, so 100 albums use 100 of the limit. A batch bigger than the whole limit gets `400`, because waiting would not help. Requests that are refused still count. A request with an invalid key gets `401` and counts as anonymous.

Only a request with a valid key makes the LLM rank an artist's similar artists. Anonymous clients get the stored ranking, or unranked `candidates` if there is none.

```bash
cargo run -- key create mu 2000   # prints the key once
```

## Deploy

On every push to `main`, CI pushes the image to GHCR and deploys it to a Droplet over SSH. The job fails unless `/healthz` shows the new commit. CI doesn't update the Droplet's copy of `deploy/`; you do. See [`deploy/`](deploy/README.md) for the stack, setup, and rollback.

Nothing runs `infra/` anymore. It describes the old Kubernetes deployment, and stays until that is destroyed. Don't run `pulumi up` there: it would point the `liner` DNS record back at the cluster.

## License

MIT
