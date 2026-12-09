#!/usr/bin/env bash
#
# Copyright (C) 2017 ScyllaDB
#

set -eu -o pipefail

# Generate P-384 keys for Certificate Authority (ca), Database node (db), and Client (cl)
for k in ca db cl; do
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-384 -out "${k}.key" &> /dev/null
done

# Generate certificate for Certificate Authority (ca)
openssl req -x509 -new -nodes -sha384 -key ca.key -days 3650 -config ca.cfg -extensions v3_ca -out ca.crt
# Generate certificate for Database node (db)
openssl req -new -sha384 -key db.key -out db.csr -config db.cfg
openssl x509 -req -sha384 -in db.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out db.crt -days 365 -extfile db.cfg -extensions v3_req
# Generate certificate for Client (cl)
openssl req -new -sha384 -key cl.key -out cl.csr -config cl.cfg
openssl x509 -req -sha384 -in cl.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out cl.crt -days 365
