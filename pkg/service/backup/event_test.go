// Copyright (C) 2026 ScyllaDB

package backup

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/scylladb/scylla-manager/backupspec"

	"github.com/scylladb/scylla-manager/v3/pkg/smevent"
	"github.com/scylladb/scylla-manager/v3/pkg/testutils"
	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
)

// TestManifestUploadedEvents tests that there is an event for each host, in the backup location of its DC.
func TestManifestUploadedEvents(t *testing.T) {
	var (
		clusterID = uuid.MustParse("6f1d5c3e-0000-4000-8000-000000000001")
		taskID    = uuid.MustParse("7a2e6d4f-0000-4000-8000-000000000002")
		runID     = uuid.MustParse("8b3f7e50-0000-4000-8000-000000000003")
		dc1       = backupspec.Location{DC: "dc1", Provider: backupspec.S3, Path: "bucket-1"}
		dc2       = backupspec.Location{DC: "dc2", Provider: backupspec.GCS, Path: "bucket-2"}
		hosts     = []hostInfo{
			{DC: "dc1", IP: "192.168.200.11", ID: "node-a", Location: dc1},
			{DC: "dc2", IP: "192.168.200.21", ID: "node-b", Location: dc2},
		}
	)

	got := manifestUploadedEvents(clusterID, taskID, runID, testSnapshotTag, hosts)

	expected := []smevent.ManifestUploaded{
		{
			ClusterID:   clusterID,
			TaskID:      taskID,
			RunID:       runID,
			SnapshotTag: testSnapshotTag,
			Provider:    backupspec.S3,
			Bucket:      "bucket-1",
			Path:        "backup/meta/cluster/6f1d5c3e-0000-4000-8000-000000000001/dc/dc1/node/node-a/task_7a2e6d4f-0000-4000-8000-000000000002_tag_sm_20091110230000UTC_manifest.json.gz",
			DC:          "dc1",
			NodeID:      "node-a",
		},
		{
			ClusterID:   clusterID,
			TaskID:      taskID,
			RunID:       runID,
			SnapshotTag: testSnapshotTag,
			Provider:    backupspec.GCS,
			Bucket:      "bucket-2",
			Path:        "backup/meta/cluster/6f1d5c3e-0000-4000-8000-000000000001/dc/dc2/node/node-b/task_7a2e6d4f-0000-4000-8000-000000000002_tag_sm_20091110230000UTC_manifest.json.gz",
			DC:          "dc2",
			NodeID:      "node-b",
		},
	}
	if diff := cmp.Diff(expected, got, testutils.UUIDComparer()); diff != "" {
		t.Fatalf("Unexpected events (-want +got):\n%s", diff)
	}
}
