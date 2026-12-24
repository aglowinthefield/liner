#!/usr/bin/env bash
# Creates each app's role and database. The postgres image runs this once, on an empty volume.
set -euo pipefail

create_app() {
  psql -v ON_ERROR_STOP=1 -U postgres -v app="$1" -v password="$2" <<'SQL'
CREATE ROLE :"app" LOGIN PASSWORD :'password';
CREATE DATABASE :"app" OWNER :"app";
REVOKE CONNECT ON DATABASE :"app" FROM PUBLIC;
SQL
}

create_app liner "$LINER_DB_PASSWORD"
create_app halfnotes "$HALFNOTES_DB_PASSWORD"
