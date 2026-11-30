======================
Backup Completed Event
======================

At the end of a successful backup run, ScyllaDB Manager logs a ``backup_completed`` event.
The event is meant to be read programmatically, and its format is versioned (see `Versioning`_).
It lists the location of every node manifest of the snapshot.

.. contents::
   :depth: 2
   :local:

When it is logged
=================

* Once per backup run, only if the run succeeded, after all its stages.
* Not by a run which failed, was stopped or only purges old snapshots (``purge_only``).
* If a stopped or failed run is resumed, the event is logged by the run which completes the backup, with its own ``run_id``.

Format
======

The event is a JSON log entry (or multiple entries, see `Splitting`_).
``sm_event`` and ``sm_event_version`` mark it as an event, ``event`` holds the payload.
Other fields (``L``, ``T``, ``N``, ``M`` and ``_trace_id`` when present) are common to all log entries
and aren't a part of the event. Select events by ``sm_event``.

.. code-block:: json

   {
     "L": "INFO",
     "T": "2026-11-30T17:19:57.551Z",
     "N": "backup.done",
     "M": "Backup completed",
     "sm_event": "backup_completed",
     "sm_event_version": 1,
     "event": {
       "part": 1,
       "parts": 1,
       "cluster_id": "babf28d3-8779-4a11-bfb0-a6cb753524af",
       "cluster_name": "my-cluster",
       "task_id": "4845c2b1-c29a-45ed-973a-6318d9360620",
       "run_id": "405409c0-ece2-11f1-b8ca-82f26906ff1a",
       "snapshot_tag": "sm_20261130171951UTC",
       "manifests": [
         {
           "provider": "s3",
           "bucket": "my-backup-bucket",
           "dc": "dc1",
           "node_id": "71617f47-3b3a-4e94-bc5a-aec208adb2a0",
           "path": "backup/meta/cluster/babf28d3-8779-4a11-bfb0-a6cb753524af/dc/dc1/node/71617f47-3b3a-4e94-bc5a-aec208adb2a0/task_4845c2b1-c29a-45ed-973a-6318d9360620_tag_sm_20261130171951UTC_manifest.json.gz"
         },
         {
           "provider": "s3",
           "bucket": "my-backup-bucket",
           "dc": "dc1",
           "node_id": "9331a528-2333-4ad5-ba51-53043dcc51ca",
           "path": "backup/meta/cluster/babf28d3-8779-4a11-bfb0-a6cb753524af/dc/dc1/node/9331a528-2333-4ad5-ba51-53043dcc51ca/task_4845c2b1-c29a-45ed-973a-6318d9360620_tag_sm_20261130171951UTC_manifest.json.gz"
         },
         {
           "provider": "s3",
           "bucket": "my-backup-bucket",
           "dc": "dc1",
           "node_id": "d9c718b2-65c9-4763-948b-622fcfb5dd91",
           "path": "backup/meta/cluster/babf28d3-8779-4a11-bfb0-a6cb753524af/dc/dc1/node/d9c718b2-65c9-4763-948b-622fcfb5dd91/task_4845c2b1-c29a-45ed-973a-6318d9360620_tag_sm_20261130171951UTC_manifest.json.gz"
         }
       ]
     }
   }

.. list-table::
   :widths: 30 70
   :header-rows: 1

   * - Field
     - Description
   * - ``sm_event``
     - Event type, ``backup_completed``.
   * - ``sm_event_version``
     - Payload version, see `Versioning`_.
   * - ``event.part``, ``event.parts``
     - Number of this part and of all parts, see `Splitting`_.
   * - ``event.cluster_id``
     - Cluster UUID.
   * - ``event.cluster_name``
     - Cluster name.
   * - ``event.task_id``
     - Backup task UUID.
   * - ``event.run_id``
     - UUID of the run which completed the backup.
   * - ``event.snapshot_tag``
     - Snapshot tag.
   * - ``event.manifests``
     - One entry per backed up node, each in the location of its data center.
   * - ``event.manifests[].provider``
     - ``s3``, ``gcs``, ``azure`` or ``localstorage``.
   * - ``event.manifests[].bucket``
     - Bucket of the backup location.
   * - ``event.manifests[].dc``
     - Node data center.
   * - ``event.manifests[].node_id``
     - Node host ID.
   * - ``event.manifests[].path``
     - Manifest path relative to the bucket, see :doc:`specification`.

Splitting
=========

Each event log entry is kept under 48KB, so a large event is logged as multiple entries (parts).

* ``event.part`` numbers the parts from 1, ``event.parts`` is their count. An event which isn't split is part 1 of 1.
* Each manifest is listed in exactly one part.
* Each part repeats all payload fields except ``manifests``. To gather a complete list of manifests,
  the manifests from each part should be joined together.

Versioning
==========

``sm_event_version`` holds the version of the event payload, currently 1.

Delivery
========

The event is logged on a best effort basis, so it can be lost or delivered multiple times by the log shipper.
It's logged as a complete JSON entry only when the ScyllaDB Manager logger (:ref:`configuration file <configuration-file>`)
uses (all are defaults):

* ``info`` or ``debug`` level,
* JSON encoding (``encoding: json``, ``development`` disabled),
* no ``sampling``, which could drop parts of a split event, as they share the log message.
