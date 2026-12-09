#!/usr/bin/env bash
#
# Copyright (C) 2026 ScyllaDB
#

# Fails unless the binary links the certified Go FIPS 140-3 module and starts in FIPS mode.
set -eu -o pipefail

BIN="$1"
info="$(go version -m "${BIN}")"
if ! grep -q 'GOFIPS140=v1\.0\.0' <<< "${info}"; then
    echo "ERROR: ${BIN} was not built with the Go FIPS 140-3 module (GOFIPS140=v1.0.0)" >&2
    exit 1
fi
godebug="$(sed -n 's/.*DefaultGODEBUG=//p' <<< "${info}" | tr ',' '\n')"
if ! grep -qx 'fips140=on' <<< "${godebug}"; then
    echo "ERROR: ${BIN} does not start in FIPS 140-3 mode (DefaultGODEBUG lacks fips140=on)" >&2
    exit 1
fi
echo "FIPS 140-3 OK: ${BIN}"
