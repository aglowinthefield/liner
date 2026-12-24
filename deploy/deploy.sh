#!/usr/bin/env bash
# Deploys one commit of one app on the Droplet.
#   deploy.sh liner|halfnotes <commit SHA>   by hand: any commit that has an image
#   deploy.sh liner|halfnotes                from CI: SSH forces this, and the client sends the SHA
# It prints only stages, because liner's CI logs are public. Details go to the log.
set -euo pipefail

cd "$(dirname "$0")"
umask 077
state=/var/lib/liner
log=$state/deploy.log
app=${1:-}
sha=${2:-${SSH_ORIGINAL_COMMAND:-}}
stage="checking the request"

say() {
  echo "$*" >&3
  echo "$(date -u +%FT%TZ) $*"
}

begin() {
  stage=$1
  say "$app $sha: $stage"
}

die() {
  say "$*"
  exit 1
}

finish() {
  local status=$?
  if ((status != 0)); then
    say "failed while $stage. See $log on the Droplet."
  fi
}

compose() { docker compose -f compose.yml --env-file /etc/liner/env "$@" </dev/null; }

# Keeps the last 5 dumps, and one from before the first deploy that failed since the last good one.
# That one stays however many attempts fail, because any of them may have migrated the database.
# $app.unproven exists from when a deploy starts containers until one passes every check.
dump() {
  local file
  file=$state/dumps/$app-$(date -u +%Y%m%dT%H%M%SZ).dump
  ./dump.sh "$app" >"$state/dumps/$app.partial"
  mv "$state/dumps/$app.partial" "$file"
  if [[ ! -e $state/$app.unproven ]]; then
    ln -f "$file" "$state/dumps/$app-last-good.dump"
  fi
  printf '%s\n' "$state/dumps/$app-2"*.dump | head -n -5 | xargs -r rm --
}

# A rebuilt image keeps its tag, so compare what runs with what was pulled.
check_images() {
  local service container image pulled
  for service in "${services[@]}"; do
    container=$(compose ps -q "$service")
    image=$(docker container inspect -f '{{.Config.Image}}' "$container")
    pulled=$(docker image inspect -f '{{.Id}}' "$image")
    [[ $(docker container inspect -f '{{.Image}}' "$container") == "$pulled" ]] ||
      die "$service does not run the image that was pulled"
  done
}

# Asks as Cloudflare does, so a wrong or expired certificate fails the deploy too.
check_liner_commit() {
  local health
  health=$(curl -sS --fail-with-body --max-time 10 --retry 5 --retry-delay 2 --retry-all-errors \
    --cacert cloudflare-origin-ca.pem --connect-to ::127.0.0.1:443 \
    https://liner.halfnotes.club/healthz) || { echo "$health"; return 1; }
  [[ $health == *"\"commit\":\"$sha\""* ]] || { echo "$health"; die "/healthz shows another commit"; }
}

# As root, this would leave files that CI's deploys can't write.
[[ $(id -un) == deploy ]] || { echo "run this as the deploy user" >&2; exit 1; }
exec 3>&1 >>"$log" 2>&1
trap finish EXIT

case $app in
  liner) services=(liner-api liner-worker) ;;
  halfnotes) services=(halfnotes-api halfnotes-web) ;;
  *) die "unknown app" ;;
esac
[[ $sha =~ ^[0-9a-f]{40}$ ]] || die "expected a 40-character commit SHA"
mkdir -p "$state/dumps"
exec 9>"$state/lock"
flock -w 900 9 || die "another deploy is still running"
rm -f "$state/dumps/$app.partial" # from a deploy that died; only the lock's holder may touch it

# Checked under the lock, so a slow CI run can't replace a newer commit. halfnotes's repo is
# private, so its CI is trusted to send the right commit.
if [[ $app == liner && -z ${2:-} ]]; then
  begin "checking that it is the tip of main"
  tip=$(git ls-remote https://github.com/aglowinthefield/liner.git refs/heads/main |
    awk '$2 == "refs/heads/main" { print $1 }')
  [[ $sha == "$tip" ]] || die "it is not the tip of main"
fi

begin "pulling images"
docker image prune --all --force # whatever earlier deploys left unused
export "${app^^}_TAG=$sha"
compose pull --quiet "${services[@]}"

begin "dumping the database"
compose up -d --wait --wait-timeout 180 postgres
dump

begin "starting containers"
touch "$state/$app.unproven"
if [[ $app == halfnotes ]]; then
  compose up -d --no-deps --wait --wait-timeout 180 "${services[@]}"
else
  compose up -d --wait --wait-timeout 180
  # Compose doesn't notice a changed Caddyfile, and Caddy doesn't notice a changed certificate.
  compose exec -T caddy caddy reload --force --config /etc/caddy/Caddyfile
fi

begin "checking what runs"
check_images
if [[ $app == liner ]]; then check_liner_commit; fi

echo "$sha" >"$state/$app.good"
rm -f "$state/$app.unproven"
say "$app $sha: deployed"
