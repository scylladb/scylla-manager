// Copyright (C) 2026 ScyllaDB

package smevent

import (
	"testing"

	"github.com/scylladb/scylla-manager/backupspec"

	"github.com/scylladb/scylla-manager/v3/pkg/testutils"
	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
)

// TestLogManifestUploaded tests the whole log line of the manifest_uploaded event.
func TestLogManifestUploaded(t *testing.T) {
	l, out := testutils.NewBufferLogger()
	logger := EventLogger(l)

	logger.LogEvent(t.Context(), ManifestUploaded{
		ClusterID:   uuid.MustParse("6f1d5c3e-0000-4000-8000-000000000001"),
		TaskID:      uuid.MustParse("7a2e6d4f-0000-4000-8000-000000000002"),
		RunID:       uuid.MustParse("8b3f7e50-0000-4000-8000-000000000003"),
		SnapshotTag: "sm_20091110230000UTC",
		Provider:    backupspec.S3,
		Bucket:      "bucket",
		Path:        "backup/meta/manifest.json.gz",
		DC:          "dc1",
		NodeID:      "node-a",
	})

	expected := `{"M":"Manifest uploaded","sm_event":"manifest_uploaded","sm_event_version":1,` +
		`"cluster_id":"6f1d5c3e-0000-4000-8000-000000000001","task_id":"7a2e6d4f-0000-4000-8000-000000000002",` +
		`"run_id":"8b3f7e50-0000-4000-8000-000000000003","snapshot_tag":"sm_20091110230000UTC","provider":"s3",` +
		`"bucket":"bucket","path":"backup/meta/manifest.json.gz","dc":"dc1","node_id":"node-a"}` + "\n"
	if out.String() != expected {
		t.Fatalf("Expected log line:\n%s\ngot:\n%s", expected, out)
	}
}
