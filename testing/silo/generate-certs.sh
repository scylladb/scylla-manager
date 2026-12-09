#!/usr/bin/env bash
#
# Copyright (C) 2026 ScyllaDB
#

# Regenerates the P-384/SHA-384 test CA and Silo server certificates in certs_ipv4 and certs_ipv6.
set -eu -o pipefail
cd "$(dirname "$0")"

SUBJ="/C=PL/ST=Malopolska/L=Krakow/O=ScyllaDB"
gen() {
    local dir="$1" san="$2"
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-384 -out "${dir}/CAs/rootCA.key"
    openssl req -x509 -new -nodes -sha384 -key "${dir}/CAs/rootCA.key" -days 3650 -subj "${SUBJ}/CN=TestCA" -out "${dir}/CAs/rootCA.pem"
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-384 -out "${dir}/private.key"
    openssl req -new -sha384 -key "${dir}/private.key" -subj "${SUBJ}/CN=scylladb.com" -out "${dir}/new_request.csr"
    openssl x509 -req -sha384 -in "${dir}/new_request.csr" -CA "${dir}/CAs/rootCA.pem" -CAkey "${dir}/CAs/rootCA.key" \
        -CAcreateserial -CAserial "${dir}/CAs/rootCA.srl" -out "${dir}/public.crt" -days 3650 \
        -extfile <(printf "subjectAltName=%s\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth" "${san}")
}

gen certs_ipv4 "IP:192.168.200.99"
gen certs_ipv6 "IP:2001:0DB9:200::99"
