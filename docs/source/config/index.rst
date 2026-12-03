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
