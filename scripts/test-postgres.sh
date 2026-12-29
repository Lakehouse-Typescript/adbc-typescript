#!/usr/bin/env bash
set -euo pipefail
: "${ADBC_POSTGRES_DRIVER:?Set the path to libadbc_driver_postgresql.so}"
bin=${PG_BIN:-$(pg_config --bindir)}
dir=$(mktemp -d)
trap '"$bin/pg_ctl" -D "$dir/data" -m immediate -w stop >/dev/null 2>&1 || true; rm -rf "$dir"' EXIT
"$bin/initdb" -D "$dir/data" --auth-local=trust --auth-host=reject --encoding=UTF8 --locale=C -U postgres >/dev/null
"$bin/pg_ctl" -D "$dir/data" -l "$dir/server.log" -o "-c listen_addresses='' -k $dir" -w start >/dev/null
export ADBC_POSTGRES_URI="postgresql:///postgres?user=postgres&host=$dir"
npm run test:native
