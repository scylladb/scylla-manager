#!/usr/bin/env bash
#
# Copyright (C) 2026 ScyllaDB
#
# Scylla images built after scylladb/scylladb@ff2df292c6 run scylla as the
# container's main process and no longer ship supervisord. The test environment
# relies on supervisord to run the agent and to stop/start/restart scylla
# without restarting the container, so put it back on such images.
#
# docker-entrypoint.py still does all the setup and then execs
# /opt/scylladb/supervisor/scylla-server.sh. That script is moved aside and
# replaced with a shim that execs supervisord, which in turn runs the original
# script as the "scylla" program. Images that still ship supervisord are left
# untouched.

set -eu -o pipefail

if [[ -x /usr/bin/supervisord ]]; then
    echo "supervisord present in the base image, nothing to do"
    exit 0
fi

SUPERVISOR_VERSION=4.3.0
dir=/opt/scylladb/supervisor

microdnf install -y python3-pip
/usr/bin/python3 -m pip install --no-cache-dir --prefix=/usr "supervisor==${SUPERVISOR_VERSION}"
microdnf clean all

install -m 0644 /tmp/supervisord/supervisord.conf /etc/supervisord.conf
mkdir -p /etc/supervisord.conf.d
install -m 0644 /tmp/supervisord/scylla-server.conf /etc/supervisord.conf.d/scylla-server.conf

# Same directory: the script sources $(dirname "$0")/scylla_util.sh.
mv "${dir}/scylla-server.sh" "${dir}/scylla-server-supervised.sh"
cat > "${dir}/scylla-server.sh" <<'SHIM'
#!/bin/bash
exec /usr/bin/supervisord -c /etc/supervisord.conf
SHIM
chmod 0755 "${dir}/scylla-server.sh"
