.. _install-manager:

=========================
Install ScyllaDB Manager
=========================

.. contents::
   :depth: 2
   :local:

.. note:: If you need to upgrade ScyllaDB Manager from a previous version please see the :doc:`Upgrade guide <upgrade/index>`.

System requirements
===================

While a minimal server can run on a system with 2 cores and 1GB RAM, the following configuration is recommended:

* **CPU** - 2vCPUs
* **Memory** - 8GB+ DRAM

.. note::  If you are running `ScyllaDB Monitoring Stack <https://monitoring.docs.scylladb.com/stable/index.html>`_ on the same server as ScyllaDB Manager, your system should also meet the minimal `Monitoring requirements <https://monitoring.docs.scylladb.com/stable/install/monitoring-stack.html#minimal-production-system-recommendations>`_.

Install package
===============

Best practice is to install ScyllaDB Manager Server on a dedicated machine, not on a ScyllaDB production node.

.. tabs::

   .. group-tab:: Debian/Ubuntu

        #. Import the ScyllaDB GPG signing keys. ScyllaDB Manager 3.10 and later repositories are signed with
           the 2026 key (``c503c686b007f39e``), older ones with the 2024 key (``a43e06657bac99e3``).

            .. code-block:: console

               sudo mkdir -p /etc/apt/keyrings
               sudo gpg --homedir /tmp --no-default-keyring --keyring /etc/apt/keyrings/scylladb.gpg --keyserver hkp://keyserver.ubuntu.com:80 --recv-keys c503c686b007f39e a43e06657bac99e3


        #. Add the ScyllaDB Manager APT repository to your system.

            .. code-block:: console
               :substitutions:

               sudo curl -o /etc/apt/sources.list.d/scylla-manager.list -L https://downloads.scylladb.com/deb/debian/|UBUNTU_SCYLLADB_LIST|


        #. Install ScyllaDB Manager packages.

            .. code-block:: console

               sudo apt update
               sudo apt install -y scylla-manager-server
               sudo apt install -y scylla-manager-client


   .. group-tab:: Centos/RHEL

        #. Add the ScyllaDB Manager RPM repository to your system.

            .. code-block:: console
               :substitutions:

               sudo curl -o /etc/yum.repos.d/scylla-manager.repo -L https://downloads.scylladb.com/rpm/centos/|CENTOS_SCYLLADB_REPO|

        #. Install ScyllaDB Manager packages.

            .. code-block:: console

               sudo yum install scylla-manager-server
               sudo yum install scylla-manager-client



Configure storage
=================

ScyllaDB Manager uses ScyllaDB to store its data.
You can either use a local one-node ScyllaDB cluster (recommended) or connect ScyllaDB Manager to a remote cluster.

Local node
----------

On the same node as you are installing ScyllaDB Manager, download and install ScyllaDB Server package.
There is no need to run the ScyllaDB setup, it is taken care of later, by the ``scyllamgr_setup`` script.
When it's installed you can jump to `Run the scyllamgr_setup script`_ section.

Remote cluster
--------------

ScyllaDB Manager configuration file ``/etc/scylla-manager/scylla-manager.yaml`` contains a database configuration section.

.. code-block:: yaml

   # ScyllaDB Manager database, used to store management data.
   database:
     hosts:
       - 127.0.0.1
   # Override default 9042 CQL port
   #  port: 5555
   #
   # Enable or disable client/server encryption.
   #  ssl: false
   #
   # Database credentials.
   #  user: user
   #  password: password
   #
   # Local datacenter name, specify if using a remote, multi-dc cluster.
   #  local_dc:
   #
   # Database connection timeout.
   #  timeout: 600ms
   #
   # Keyspace for management data, for create statement see /etc/scylla-manager/create_keyspace.cql.tpl.
   #  keyspace: scylla_manager

Using an editor open the file and change relevant parameters.

**Procedure**

#. Edit the ``hosts`` parameter, change the IP address to the IP address or addressees of the remote cluster.

#. If authentication is needed, uncomment and edit the ``user`` and ``password`` parameters.

#. If it's a single DC cluster, ScyllaDB Manager keyspace using NetworkTopologyStrategy would be created.
   Refer to `ScyllaDB Architecture - Fault Tolerance <https://docs.scylladb.com/architecture/architecture-fault-tolerance/>`_ for more information on replication.
   It would have replication factor equal to the amount of racks in each data center. In case where this setup could lead to reduced availability
   (total replication factor smaller than 3), replication factor will be increased up to 3 (depending on node count) regardless of the rack count.

#. If it's a multi DC cluster, create a keyspace named ``scylla_manager`` yourself.
   You can use a different keyspace name, just remember to adjust the ``keyspace`` parameter value.
   Set ``local_dc`` parameter to DC the closest to ScyllaDB Manager Server.

#. If client/server encryption is enabled, uncomment and set the ``ssl`` parameter to ``true``.
   Additional SSL configuration options can be set in the ``ssl`` configuration section.

.. code-block:: yaml

   # Optional custom client/server encryption options.
   #ssl:
   # CA certificate used to validate server cert. If not set will use host's root CA set.
   #  cert_file:
   #
   # Verify the hostname and server cert.
   #  validate: true
   #
   # Client certificate and key in PEM format. It has to be provided when
   # client_encryption_options.require_client_auth=true is set on server.
   #  user_cert_file:
   #  user_key_file

Sample configuration of ScyllaDB Manager working with a remote cluster with authentication and replication factor 3 could look like this.

.. code-block:: yaml

   database:
     hosts:
       - 198.100.51.11
       - 198.100.51.12
     user: user
     password: password

Sample mTLS configuration on the ScyllaDB Manager side (``scylla-manager.yaml``):

.. code-block:: yaml

   database:
     hosts:
       - 198.100.51.11
     port: 9142
     ssl: true

   ssl:
     validate: true
     cert_file: /etc/scylla-manager/certs/ca.crt
     user_cert_file: /etc/scylla-manager/certs/cl.crt
     user_key_file: /etc/scylla-manager/certs/cl.key

Sample mTLS `configuration <https://docs.scylladb.com/manual/stable/reference/configuration-parameters.html>`_ on the ScyllaDB side (``scylla.yaml``):

.. code-block:: yaml

   native_transport_port_ssl: 9142

   client_encryption_options:
     enabled: true
     require_client_auth: true
     certificate: /etc/scylla/certs/db.crt
     keyfile: /etc/scylla/certs/db.key
     truststore: /etc/scylla/certs/ca.crt

Other TLS variants can be configured by disabling options like ``ssl.validate`` in ``scylla-manager.yaml`` or ``client_encryption_options.require_client_auth`` in ``scylla.yaml``.

Encryption at rest
------------------

ScyllaDB Manager stores the credentials of managed clusters in its database as they are.
This includes ScyllaDB Manager Agent auth tokens, CQL and Alternator credentials, and TLS client keys.
To protect them on disk, enable `Encryption at Rest <https://docs.scylladb.com/manual/stable/operating-scylla/security/encryption-at-rest.html>`_
on the ScyllaDB cluster used by ScyllaDB Manager, no matter if it is a local node or a remote cluster.
Example configuration in ``scylla.yaml``:

.. code-block:: yaml

   # Encrypts tables, including the ScyllaDB Manager keyspace.
   user_info_encryption:
     enabled: true
     key_provider: LocalFileSystemKeyProviderFactory
     secret_key_file: /etc/scylla/encryption_keys/secret_key
     cipher_algorithm: AES/CBC/PKCS5Padding
     secret_key_strength: 256 # Default is 128.

   # Encrypts commit logs and hints, which can hold the same data.
   system_info_encryption:
     enabled: true
     key_provider: LocalFileSystemKeyProviderFactory
     secret_key_file: /etc/scylla/encryption_keys/system_keys/system_key
     cipher_algorithm: AES/CBC/PKCS5Padding
     secret_key_strength: 256 # Default is 128.

Run the scyllamgr_setup script
==============================

The ScyllaDB Manager setup script automates configuration of ScyllaDB Manager by asking you some questions.
It can be run in non-interactive mode by using flags.

.. code-block:: none

   scyllamgr_setup -h
   Usage: scyllamgr_setup [-y][--no-scylla-setup][--no-enable-service][--no-check-for-updates]

   Options:
     -y, --assume-yes          assume that the answer to any question which would be asked is yes
     --no-scylla-setup         skip setting up and enabling local Scylla instance as a storage backend for ScyllaDB Manager
     --no-enable-service       skip enabling service
     --no-check-for-updates    skip enabling periodic check for updates
     -h, --help                print this help

   Interactive mode is enabled when no flags are provided.

Run the ``scyllamgr_setup`` script to configure the service.

Enable bash script completion
=============================

Enable bash completion for sctool (the ScyllaDB Manager CLI) in the current bash session.
Alternatively, you can just open a new terminal.

.. code-block:: none

   source /etc/bash_completion.d/sctool.bash

Start ScyllaDB Manager service
===============================

ScyllaDB Manager integrates with ``systemd`` and can be started and stopped using ``systemctl`` command.

**Procedure**

#. Start the ScyllaDB Manager server service.

   .. code-block:: none

      sudo systemctl start scylla-manager.service

#. Verify the ScyllaDB Manager server service is running.

   .. code-block:: none
      
      sudo systemctl status scylla-manager.service -l
      ● scylla-manager.service - ScyllaDB Manager Server
         Loaded: loaded (/usr/lib/systemd/system/scylla-manager.service; enabled; vendor preset: disabled)
         Active: active (running) since Wed 2019-10-30 11:00:01 UTC; 20s ago
       Main PID: 5805 (scylla-manager)
         CGroup: /system.slice/scylla-manager.service
                 └─5805 /usr/bin/scylla-manager

   .. note:: The first time you start ScyllaDB Manager it may take a while. It creates a database schema. Follow the logs to see the progress.

#. Confirm sctool is running by displaying the sctool version.

   .. code-block:: none

      sctool version
      Client version: 2.1-0.20200401.ce91f2ad
      Server version: 2.1-0.20200401.ce91f2ad


Next steps
==========

* :doc:`Install ScyllaDB Manager Agent <install-scylla-manager-agent>`
