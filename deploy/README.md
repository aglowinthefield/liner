# The Droplet

One DigitalOcean Droplet runs liner, halfnotes, Postgres, Redis, and Caddy from `compose.yml`. Only Caddy publishes a port, 443, and it expects Cloudflare in front of it.

| File | Purpose |
| --- | --- |
| `compose.yml` | Every container. halfnotes's two sit in their own section |
| `caddy/Caddyfile` | One site per app, TLS, and logs without headers |
| `deploy.sh` | Deploys one commit of one app |
| `dump.sh` | Writes one app's database to stdout |
| `postgres-init.sh` | Creates a role and database per app on the first start |
| `cloudflare-origin-ca.pem` | [Cloudflare's Origin CA roots](https://developers.cloudflare.com/ssl/origin-configuration/origin-ca/), which `deploy.sh` checks the certificate against |
| `alloy/config.alloy`, `alerts.yml` | Metrics, logs, and alert rules for Grafana Cloud |
| `env.example` | The secrets the stack needs |

On the Droplet:

| Path | Contents |
| --- | --- |
| `/opt/deploy/` | A copy of this directory. Only you update it, so no commit that CI deploys can break the scripts |
| `/etc/liner/env` | Secrets, from `env.example` |
| `/etc/liner/tls/` | `origin.pem` and `origin.key`, a Cloudflare Origin CA certificate for `halfnotes.club` and `*.halfnotes.club` |
| `/var/lib/liner/` | `deploy.log`, the deployed commits, and `dumps/` |

## Set up

Do all of this before the first push that runs CI's `deploy` job. That push builds the first image and starts the stack.

1. Create the Droplet with Ubuntu 24.04, weekly backups, and your own SSH key.

2. Add a DigitalOcean firewall. Allow inbound TCP 22 from anywhere, inbound TCP 443 from [Cloudflare's ranges](https://www.cloudflare.com/ips/) only, and all outbound traffic.

3. From your checkout of this repo, copy this directory to the Droplet. It copies what is committed, so it doesn't need to be on `main` yet.

   ```bash
   git archive HEAD deploy | ssh root@<address> tar -x -C /opt
   ```

4. As root on the Droplet, install Docker, add swap, and create the `deploy` user. Membership of the `docker` group makes that user equivalent to root.

   ```bash
   apt-get update && apt-get install -y curl git
   curl -fsSL https://get.docker.com | sh
   fallocate -l 2G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
   echo '/swapfile none swap sw 0 0' >> /etc/fstab
   useradd --create-home --shell /bin/bash --groups docker deploy
   install -d -o deploy -g deploy -m 700 /var/lib/liner /home/deploy/.ssh
   install -d -m 755 /etc/liner && install -d -m 700 /etc/liner/tls
   install -o deploy -g deploy -m 600 /opt/deploy/env.example /etc/liner/env
   ```

5. Fill in `/etc/liner/env`, and put the certificate and its key in `/etc/liner/tls/` with mode 600. To check the file, run this command, which prints nothing when it is valid:

   ```bash
   docker compose -f /opt/deploy/compose.yml --env-file /etc/liner/env config --quiet
   ```

6. On your machine, create a key pair each for liner's CI, halfnotes's CI, and backups:

   ```bash
   for name in liner-ci halfnotes-ci backup; do ssh-keygen -t ed25519 -N '' -C $name -f $name; done
   ```

   Put the public halves in `/home/deploy/.ssh/authorized_keys`, owned by `deploy` with mode 600. Each key can only run the command in its line.

   ```text
   restrict,command="/opt/deploy/deploy.sh liner" ssh-ed25519 AAAA... liner-ci
   restrict,command="/opt/deploy/deploy.sh halfnotes" ssh-ed25519 AAAA... halfnotes-ci
   restrict,command="/opt/deploy/dump.sh" ssh-ed25519 AAAA... backup
   ```

7. Log the `deploy` user in to GHCR, because halfnotes's images are private, and GitHub may make liner's private at first. The password is a classic GitHub token with only `read:packages`.

   ```bash
   sudo -u deploy -H docker login ghcr.io -u aglowinthefield
   ```

8. In Cloudflare, set the SSL mode to **Full (strict)**, turn on **Always Use HTTPS**, because the Droplet doesn't listen on port 80, and add a proxied `A` record for `liner-next.halfnotes.club`.

   - Leave the `liner` and `halfnotes.club` records alone until cutover, after the final database restore.
   - Don't add an `AAAA` record. Docker hides the source address of IPv6 connections, so every caller would share one rate limit.

9. In this repo's GitHub settings, add three **secrets**. Don't use variables: Actions prints those in its public logs.

   | Secret | Value |
   | --- | --- |
   | `DEPLOY_SSH_KEY` | The private half of the `liner-ci` key |
   | `DEPLOY_HOST` | The Droplet's IP address |
   | `DEPLOY_KNOWN_HOSTS` | The output of `ssh-keyscan -t ed25519 <address>`, checked against `/etc/ssh/ssh_host_ed25519_key.pub` on the Droplet |

10. Test the key from your machine. The Droplet must answer `expected a 40-character commit SHA`.

    ```bash
    ssh -i liner-ci -o IdentitiesOnly=yes -o ControlPath=none deploy@<address> test
    ```

11. Push to `main`. When CI is green, `https://liner-next.halfnotes.club/healthz` shows that commit.

## Cloudflare rules

Cloudflare doesn't cache JSON unless a rule makes it eligible. Create one **Cache Rule**:

- **Expression:** `(http.host eq "liner.halfnotes.club" and starts_with(http.request.uri.path, "/v1/") and not has_key(http.request.headers, "x-liner-key") and not http.request.headers.truncated)`
- **Cache eligibility:** Eligible for cache
- **Edge TTL:** Use cache-control header if present, bypass cache if not
- **Browser TTL:** Respect origin TTL

Don't leave out the `has_key` part. Without it, Cloudflare can answer a request with an API key from its cache, and the request never reaches liner to start a ranking. Keep the `truncated` part too: when a request has too many headers, Cloudflare drops some from the list that `has_key` checks, and the key can be one of them.

Don't set a TTL that ignores `Cache-Control`, or Cloudflare keeps pending answers.

Create one **rate limiting rule**: when the path starts with `/v1/`, block an IP address for 10 seconds after 100 requests in 10 seconds. Cached answers and requests with an API key count toward it.

## Deploy

CI connects as `deploy` and sends the commit SHA. For liner, `deploy.sh` refuses any commit that isn't the tip of `main`. It then pulls the images, dumps the app's database, starts the containers, and waits for their health checks. Last, it checks that they run the pulled images and, for liner, that `/healthz` shows the commit through Caddy.

If a step fails, the job goes red and nothing rolls back.

CI's log shows only the stage that failed. The details are in `/var/lib/liner/deploy.log`, which only `deploy` and root can read. For a container's own log, run `docker logs liner-droplet-liner-api-1`.

To deploy a commit by hand, run this on the Droplet:

```bash
sudo -u deploy -H /opt/deploy/deploy.sh liner <commit SHA>
```

## Change the stack

CI deploys only images. After a change to `deploy/`, `/etc/liner/env`, or the certificate:

1. If `deploy/` changed, copy it again as in step 3 of the setup. If a commit needs the change, copy it before you push that commit.
2. Deploy the running commit by hand. `/var/lib/liner/liner.good` holds it. If halfnotes's section or secrets changed, do the same for `halfnotes`.
3. If `alloy/` changed, run `docker restart liner-droplet-alloy-1`.

## Roll back

If the bad commit added no migration, deploy the older SHA by hand. The next push to `main` replaces it.

If it did add one, sqlx refuses to start the older image, so restore a dump first. This loses every write since the dump. `/var/lib/liner/dumps/` holds the last 5 of each app, and `<app>-last-good.dump`. While deploys are failing, use `last-good`: it is from before the first failure.

```bash
docker stop liner-droplet-liner-api-1 liner-droplet-liner-worker-1
docker exec -i liner-droplet-postgres-1 pg_restore -U postgres \
  --clean --if-exists --create --exit-on-error -d postgres < /var/lib/liner/dumps/<file>.dump
```

## Back up

The backup key writes a dump to stdout. `pg_restore` reads it. Each dump replaces the previous one only when it is complete.

```bash
umask 077
for app in liner halfnotes; do
  ssh -i backup -o IdentitiesOnly=yes -o ControlPath=none deploy@<address> $app > $app.partial &&
    mv $app.partial $app.dump
done
```

## Monitor

To start Alloy, fill in the Grafana Cloud values in `/etc/liner/env`, uncomment `COMPOSE_PROFILES`, and deploy the running commit by hand. Load the alert rules with [mimirtool](https://grafana.com/docs/mimir/latest/manage/tools/mimirtool/):

```bash
mimirtool rules load --address=<Prometheus URL without /api/prom/push> --id=<Prometheus user> --key=<token> deploy/alerts.yml
```
