// Copyright (C) 2026 ScyllaDB

package backup

import (
	"encoding/json"
	"strings"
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

// TestManifestDeletedEvent tests that the event describes the deleted manifest, with the ID of the run which deleted it.
func TestManifestDeletedEvent(t *testing.T) {
	var (
		clusterID = uuid.MustParse("6f1d5c3e-0000-4000-8000-000000000001")
		taskID    = uuid.MustParse("7a2e6d4f-0000-4000-8000-000000000002")
		runID     = uuid.MustParse("8b3f7e50-0000-4000-8000-000000000003")
		m         = backupspec.ManifestInfo{
			Location:    backupspec.Location{DC: "dc1", Provider: backupspec.S3, Path: "bucket-1"},
			DC:          "dc1",
			ClusterID:   clusterID,
			NodeID:      "node-a",
			TaskID:      taskID,
			SnapshotTag: testSnapshotTag,
		}
	)

	testCases := []struct {
		name     string
		runID    uuid.UUID
		expected smevent.ManifestDeleted
	}{
		{
			name:  "deleted by backup run",
			runID: runID,
			expected: smevent.ManifestDeleted{
				ClusterID:      clusterID,
				ManifestTaskID: taskID,
				RunID:          runID,
				SnapshotTag:    testSnapshotTag,
				Provider:       backupspec.S3,
				Bucket:         "bucket-1",
				Path:           "backup/meta/cluster/6f1d5c3e-0000-4000-8000-000000000001/dc/dc1/node/node-a/task_7a2e6d4f-0000-4000-8000-000000000002_tag_sm_20091110230000UTC_manifest.json.gz",
				DC:             "dc1",
				NodeID:         "node-a",
			},
		},
		{
			name:  "deleted by sctool backup delete",
			runID: uuid.Nil,
			expected: smevent.ManifestDeleted{
				ClusterID:      clusterID,
				ManifestTaskID: taskID,
				RunID:          uuid.Nil,
				SnapshotTag:    testSnapshotTag,
				Provider:       backupspec.S3,
				Bucket:         "bucket-1",
				Path:           "backup/meta/cluster/6f1d5c3e-0000-4000-8000-000000000001/dc/dc1/node/node-a/task_7a2e6d4f-0000-4000-8000-000000000002_tag_sm_20091110230000UTC_manifest.json.gz",
				DC:             "dc1",
				NodeID:         "node-a",
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := manifestDeletedEvent(tc.runID, &m)
			if diff := cmp.Diff(tc.expected, got, testutils.UUIDComparer()); diff != "" {
				t.Fatalf("Unexpected event (-want +got):\n%s", diff)
			}
		})
	}
}

// TestLogManifestDeleted tests that the event is logged for a regular manifest, but not for a temporary one.
func TestLogManifestDeleted(t *testing.T) {
	const path = "backup/meta/cluster/6f1d5c3e-0000-4000-8000-000000000001/dc/dc1/node/node-a/task_7a2e6d4f-0000-4000-8000-000000000002_tag_sm_20091110230000UTC_manifest.json.gz"
	var (
		clusterID = uuid.MustParse("6f1d5c3e-0000-4000-8000-000000000001")
		taskID    = uuid.MustParse("7a2e6d4f-0000-4000-8000-000000000002")
		runID     = uuid.MustParse("8b3f7e50-0000-4000-8000-000000000003")
	)

	testCases := []struct {
		name      string
		temporary bool
		logged    bool
	}{
		{name: "regular manifest", temporary: false, logged: true},
		{name: "temporary manifest", temporary: true, logged: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := backupspec.ManifestInfo{
				Location:    backupspec.Location{DC: "dc1", Provider: backupspec.S3, Path: "bucket-1"},
				DC:          "dc1",
				ClusterID:   clusterID,
				NodeID:      "node-a",
				TaskID:      taskID,
				SnapshotTag: testSnapshotTag,
				Temporary:   tc.temporary,
			}
			l, out := testutils.NewBufferLogger()

			logManifestDeleted(t.Context(), smevent.EventLogger(l), runID, &m)

			if !tc.logged {
				if out.String() != "" {
					t.Fatalf("Expected no event, got %q", out.String())
				}
				return
			}
			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			if len(lines) != 1 {
				t.Fatalf("Expected exactly one line, got %q", out.String())
			}
			var event struct {
				SMEvent string `json:"sm_event"`
				Path    string `json:"path"`
			}
			if err := json.Unmarshal([]byte(lines[0]), &event); err != nil {
				t.Fatalf("Unmarshal %q: %s", lines[0], err)
			}
			if event.SMEvent != "manifest_deleted" {
				t.Fatalf("Expected manifest_deleted event, got %q", event.SMEvent)
			}
			if event.Path != path {
				t.Fatalf("Expected path %q, got %q", path, event.Path)
			}
		})
	}
}
