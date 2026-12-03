===================
Configuration Files
===================

.. toctree::
   :hidden:
   :maxdepth: 2

   scylla-manager-config
   scylla-manager-agent-config

This page is where you will find information on ScyllaDB Manager and ScyllaDB Manager Agent configuration files.

FIPS 140-3
==========

ScyllaDB Manager binaries are built with the NIST-certified Go Cryptographic Module (``GOFIPS140=v1.0.0``)
and start in FIPS 140-3 mode by default. TLS is limited to FIPS-approved protocol versions, key exchanges,
cipher suites and certificates (for example, RSA keys shorter than 2048 bits are rejected).
To opt out at runtime, set the ``GODEBUG=fips140=off`` environment variable.

TLS
===

HTTPS of ScyllaDB Manager and ScyllaDB Manager Agent defaults to TLS 1.3 (``tls_version: TLSv1.3``).
Key exchange is restricted to P-384 and the SecP384r1MLKEM1024 post-quantum hybrid.
With ``tls_version: TLSv1.2``, TLS 1.2 connections are restricted to the ECDHE AES-256-GCM-SHA384 cipher suites.

.. note:: Upgrade compatibility: clients that support only P-256 or X25519 key exchange,
   or only the AES-128-GCM and ChaCha20-Poly1305 TLS 1.2 cipher suites, can no longer connect.
