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
and start in FIPS 140-3 mode by default. The ``Using config`` startup log line reports ``fips140``.

In FIPS mode, wherever a certificate chain is verified, certificates with RSA keys shorter than 2048 bits
or SHA-1 signatures are rejected, including CA certificates higher in the chain.
This affects TLS connections to object storage (backup and restore) and client certificates
sent to the ScyllaDB Manager server when ``tls_ca_file`` is set.
Certificates that ScyllaDB Manager and ScyllaDB Manager Agent serve are not affected.
TLS 1.2 peers must also support Extended Master Secret.

To opt out at runtime, set the ``GODEBUG=fips140=off`` environment variable.
``GODEBUG=fips140ems=0`` drops only the Extended Master Secret requirement and keeps FIPS mode on.

TLS
===

HTTPS of ScyllaDB Manager and ScyllaDB Manager Agent defaults to ``tls_version: TLSv1.3``:
TLS 1.3 only, with key exchange restricted to P-384 and the SecP384r1MLKEM1024 post-quantum hybrid.
TLS 1.3 cipher suites are not configurable in Go, and clients usually negotiate ``TLS_AES_128_GCM_SHA256``.

``tls_version: TLSv1.2`` is a compatibility setting. It also accepts TLS 1.2 with the ECDHE AES-GCM and
ChaCha20-Poly1305 cipher suites, and Go's default key exchanges (for example P-256).
In FIPS mode, ChaCha20-Poly1305 and plain X25519 are not available.

When ``tls_cert_file`` is not set, the generated self-signed certificate uses an ECDSA P-384 key.
Clients that accept only P-256 certificates need ``tls_cert_file`` with a certificate they support.

By default, ScyllaDB Manager connects to agents with TLS 1.3 and P-384 key exchange,
regardless of the agent's ``tls_version``. If a TLS-terminating device between ScyllaDB Manager and
the agents (a proxy, load balancer or TLS-inspecting firewall) doesn't support TLS 1.3, allow TLS 1.2
in the ScyllaDB Manager server configuration:

.. code-block:: yaml

   agent_client:
     tls_version: TLSv1.2

.. note:: Upgrade compatibility: with the default ``tls_version``, clients that support only TLS 1.2,
   or only P-256 or X25519 key exchange, can no longer connect. Set ``tls_version: TLSv1.2`` for them.
   In FIPS mode (the default), plain X25519 is not available even with ``TLSv1.2``, so X25519-only clients
   also need ``GODEBUG=fips140=off``.
   An agent behind a proxy or load balancer that supports only TLS 1.2 can no longer be reached by
   ScyllaDB Manager, even with ``tls_version: TLSv1.2`` on the agent. Set ``tls_version: TLSv1.2`` under
   ``agent_client`` in the ScyllaDB Manager server configuration for it.
