#!/usr/bin/env bash
# Writes one app's database to stdout as a pg_dump custom-format archive.
#   dump.sh liner|halfnotes
# As an SSH forced command it takes the name from the client: ssh deploy@droplet liner
set -euo pipefail

app=${1:-${SSH_ORIGINAL_COMMAND:-}}
case $app in
  liner | halfnotes) ;;
  *) echo "usage: dump.sh liner|halfnotes" >&2; exit 2 ;;
esac

exec docker exec liner-droplet-postgres-1 pg_dump -U postgres --format=custom "$app"
