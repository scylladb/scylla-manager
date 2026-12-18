<a id="events"></a>

# Events

Events are structured JSON log lines meant to be consumed programmatically.

## Enabling events

Events are disabled by default. They are enabled in the [configuration file](https://manager.docs.scylladb.com/master/config/scylla-manager-config.md#configuration-file):

```yaml
events:
  enabled: true
```

Older versions of ScyllaDB Manager fail to start when the `events` section is present.

Events are written to stderr, one JSON object per line, regardless of the `logger` configuration.
When ScyllaDB Manager runs as a systemd service, they land in the journal together with its other logs.

## Format

Events are marked by the `sm_event` field. Every event contains:

| Field              | Description                           |
|--------------------|---------------------------------------|
| `sm_event`         | Event type, e.g. `manifest_uploaded`. |
| `sm_event_version` | Version of the event type (integer).  |

The remaining fields depend on the event type and version.
Event lines also contain fields present in all ScyllaDB Manager log lines, such as `T`, `L` and `M`,
which aren’t part of the event.

### Delivery

An event can be logged more than once, e.g. when ScyllaDB Manager stops unexpectedly during a backup run that is later resumed.
In some cases an event isn’t logged at all, see the description of each event type.

## Event types

### manifest_uploaded

Logged by a backup run for each node, once the manifests of all nodes are in their final location.

* It’s logged right after the manifest move stage, even if a later stage of the run fails.
* If the run fails or is stopped before logging it, a later run of the backup logs it, with its own `run_id`.
* It’s not logged by `--purge-only` runs.

| Field          | Description                                                                    |
|----------------|--------------------------------------------------------------------------------|
| `cluster_id`   | ID of the cluster in ScyllaDB Manager.                                         |
| `task_id`      | ID of the backup task.                                                         |
| `run_id`       | ID of the backup run which moved the manifest.                                 |
| `snapshot_tag` | Snapshot tag, e.g. `sm_20261130171951UTC`.                                     |
| `provider`     | Backup location provider, e.g. `s3`, `gcs`, `azure`.                           |
| `bucket`       | Bucket name, the `<bucket>` part of the backup location `<provider>:<bucket>`. |
| `path`         | Path of the manifest file in the bucket.                                       |
| `dc`           | Data center of the node.                                                       |
| `node_id`      | Host ID of the node.                                                           |

Example (version 1):

```json
{
  "L": "INFO",
  "T": "2026-12-07T09:24:47.822Z",
  "M": "Manifest uploaded",
  "sm_event": "manifest_uploaded",
  "sm_event_version": 1,
  "cluster_id": "4f66676d-99cb-4369-965f-ffbdb98553c4",
  "task_id": "ed6ef19a-46e6-40d1-9645-d9465dd6801e",
  "run_id": "0201dc69-f220-11f1-b828-4865ee11f971",
  "snapshot_tag": "sm_20261207092439UTC",
  "provider": "s3",
  "bucket": "backuptest-capture",
  "path": "backup/meta/cluster/4f66676d-99cb-4369-965f-ffbdb98553c4/dc/dc1/node/70e4d85b-9f32-412b-8308-9f1a27693eaf/task_ed6ef19a-46e6-40d1-9645-d9465dd6801e_tag_sm_20261207092439UTC_manifest.json.gz",
  "dc": "dc1",
  "node_id": "70e4d85b-9f32-412b-8308-9f1a27693eaf",
  "_trace_id": "yokfqmQLSmSG8cQkBYf0GQ"
}
```

### manifest_deleted

Logged for each node manifest deleted from the backup location, right after its manifest file is deleted.

* Manifests are deleted by the retention purge of a backup run, including `--purge-only` runs,
  and by [sctool backup delete](https://manager.docs.scylladb.com/master/sctool/backup.md#backup-delete).
* Retention purge checks all manifests of the cluster in the task’s backup locations against the retention policy
  of the task which created them, so it can also delete manifests of the cluster’s other tasks and of deleted tasks.
* Snapshots protected by retention lock or event-based hold aren’t deleted while they are protected.
* The snapshot’s backup files are deleted first and its manifest file last. Files still used by other snapshots are kept.
* It’s also logged for manifests for which `manifest_uploaded` wasn’t logged,
  e.g. manifests uploaded by older versions of ScyllaDB Manager or while events were disabled.
* It’s not logged for temporary manifests of backups which didn’t finish, for which `manifest_uploaded` isn’t logged either.
* It’s not logged when the deletion fails, as the manifest stays in the backup location.
  If the manifest is deleted later, the event is logged then.
* It isn’t logged if ScyllaDB Manager stops right after deleting the manifest file and before logging the event.

| Field          | Description                                                                                                                                                                              |
|----------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `cluster_id`   | ID of the cluster in ScyllaDB Manager.                                                                                                                                                   |
| `task_id`      | ID of the backup task which created the manifest. It can differ from the task of the run which deleted it.                                                                               |
| `run_id`       | ID of the backup run which deleted the manifest.<br/>It’s `00000000-0000-0000-0000-000000000000` when the manifest was deleted with `sctool backup delete`, which isn’t part of any run. |
| `snapshot_tag` | Snapshot tag, e.g. `sm_20261130171951UTC`.                                                                                                                                               |
| `provider`     | Backup location provider, e.g. `s3`, `gcs`, `azure`.                                                                                                                                     |
| `bucket`       | Bucket name, the `<bucket>` part of the backup location `<provider>:<bucket>`.                                                                                                           |
| `path`         | Path of the manifest file in the bucket.<br/>Together with `bucket`, it’s the same as in the `manifest_uploaded` event of the manifest, if it was logged.                                |
| `dc`           | Data center of the node.                                                                                                                                                                 |
| `node_id`      | Host ID of the node.                                                                                                                                                                     |

Example (version 1):

```json
{
  "L": "INFO",
  "T": "2026-12-14T09:24:52.316Z",
  "M": "Manifest deleted",
  "sm_event": "manifest_deleted",
  "sm_event_version": 1,
  "cluster_id": "4f66676d-99cb-4369-965f-ffbdb98553c4",
  "task_id": "ed6ef19a-46e6-40d1-9645-d9465dd6801e",
  "run_id": "2ae61c69-f7a0-11f1-b828-4865ee11f971",
  "snapshot_tag": "sm_20261207092439UTC",
  "provider": "s3",
  "bucket": "backuptest-capture",
  "path": "backup/meta/cluster/4f66676d-99cb-4369-965f-ffbdb98553c4/dc/dc1/node/70e4d85b-9f32-412b-8308-9f1a27693eaf/task_ed6ef19a-46e6-40d1-9645-d9465dd6801e_tag_sm_20261207092439UTC_manifest.json.gz",
  "dc": "dc1",
  "node_id": "70e4d85b-9f32-412b-8308-9f1a27693eaf",
  "_trace_id": "Qm3xT0bVRZ2u9kLc1hW8aA"
}
```

## Versioning

Each event type is versioned separately with `sm_event_version`.
