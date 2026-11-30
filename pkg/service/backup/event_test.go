// Copyright (C) 2026 ScyllaDB

package backup

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/scylladb/scylla-manager/backupspec"
	"github.com/scylladb/scylla-manager/v3/pkg/testutils"
	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
)

const testClusterName = "test-cluster"

// TestNewBackupCompletedEvents tests that a backup_completed event lists manifests of all hosts,
// sorted by DC and node ID, in a single part.
func TestNewBackupCompletedEvents(t *testing.T) {
	var (
		clusterID = uuid.MustParse("6f1d5c3e-0000-4000-8000-000000000001")
		taskID    = uuid.MustParse("7a2e6d4f-0000-4000-8000-000000000002")
		runID     = uuid.MustParse("8b3f7e50-0000-4000-8000-000000000003")
		dc1       = backupspec.Location{DC: "dc1", Provider: backupspec.S3, Path: "bucket-1"}
		dc2       = backupspec.Location{DC: "dc2", Provider: backupspec.GCS, Path: "bucket-2"}
		hosts     = []hostInfo{
			{DC: "dc2", IP: "192.168.200.21", ID: "node-c", Location: dc2},
			{DC: "dc1", IP: "192.168.200.12", ID: "node-b", Location: dc1},
			{DC: "dc1", IP: "192.168.200.11", ID: "node-a", Location: dc1},
		}
	)

	events, err := newBackupCompletedEvents(clusterID, testClusterName, taskID, runID, testSnapshotTag, hosts)
	if err != nil {
		t.Fatal(err)
	}

	expected := []backupCompletedEvent{
		{
			Part:        1,
			Parts:       1,
			ClusterID:   clusterID,
			ClusterName: testClusterName,
			TaskID:      taskID,
			RunID:       runID,
			SnapshotTag: testSnapshotTag,
			Manifests: []manifestRef{
				{
					Provider: "s3",
					Bucket:   "bucket-1",
					DC:       "dc1",
					NodeID:   "node-a",
					Path:     "backup/meta/cluster/6f1d5c3e-0000-4000-8000-000000000001/dc/dc1/node/node-a/task_7a2e6d4f-0000-4000-8000-000000000002_tag_sm_20091110230000UTC_manifest.json.gz",
				},
				{
					Provider: "s3",
					Bucket:   "bucket-1",
					DC:       "dc1",
					NodeID:   "node-b",
					Path:     "backup/meta/cluster/6f1d5c3e-0000-4000-8000-000000000001/dc/dc1/node/node-b/task_7a2e6d4f-0000-4000-8000-000000000002_tag_sm_20091110230000UTC_manifest.json.gz",
				},
				{
					Provider: "gcs",
					Bucket:   "bucket-2",
					DC:       "dc2",
					NodeID:   "node-c",
					Path:     "backup/meta/cluster/6f1d5c3e-0000-4000-8000-000000000001/dc/dc2/node/node-c/task_7a2e6d4f-0000-4000-8000-000000000002_tag_sm_20091110230000UTC_manifest.json.gz",
				},
			},
		},
	}
	if diff := cmp.Diff(expected, events, testutils.UUIDComparer()); diff != "" {
		t.Fatalf("Unexpected events (-want +got):\n%s", diff)
	}
}

// TestNewBackupCompletedEventsSplit tests that a backup_completed event of a large cluster is split
// into parts which fit into the max event size, describe the same backup run and join back into all manifests.
func TestNewBackupCompletedEventsSplit(t *testing.T) {
	const nodes = 1000

	var (
		clusterID = uuid.MustParse("6f1d5c3e-0000-4000-8000-000000000001")
		taskID    = uuid.MustParse("7a2e6d4f-0000-4000-8000-000000000002")
		runID     = uuid.MustParse("8b3f7e50-0000-4000-8000-000000000003")
		location  = backupspec.Location{Provider: backupspec.S3, Path: "scylla-cloud-backup-170112-1234567-abcdef"}
		hosts     []hostInfo
	)
	for i := range nodes {
		hosts = append(hosts, hostInfo{
			DC:       "AWS_US_EAST_1",
			IP:       fmt.Sprintf("10.0.%d.%d", i/256, i%256),
			ID:       fmt.Sprintf("2d1c5b4a-0000-4000-8000-%012d", i),
			Location: location,
		})
	}

	events, err := newBackupCompletedEvents(clusterID, testClusterName, taskID, runID, testSnapshotTag, hosts)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) < 2 {
		t.Fatalf("Expected event to be split, got %d parts", len(events))
	}

	var nodeIDs []string
	for i, part := range events {
		marshaledPart, err := json.Marshal(part)
		if err != nil {
			t.Fatal(err)
		}
		if len(marshaledPart) > eventMaxSize {
			t.Errorf("Part %d has %d bytes, expected at most %d", i+1, len(marshaledPart), eventMaxSize)
		}
		if part.Part != i+1 || part.Parts != len(events) {
			t.Errorf("Part %d is numbered %d/%d, expected %d/%d", i+1, part.Part, part.Parts, i+1, len(events))
		}
		if part.ClusterID != clusterID || part.ClusterName != testClusterName || part.TaskID != taskID ||
			part.RunID != runID || part.SnapshotTag != testSnapshotTag {
			t.Errorf("Part %d doesn't describe the backup run: %+v", part.Part, part)
		}
		for _, manifest := range part.Manifests {
			nodeIDs = append(nodeIDs, manifest.NodeID)
		}
	}

	var expectedNodeIDs []string
	for i := range hosts {
		expectedNodeIDs = append(expectedNodeIDs, hosts[i].ID)
	}
	slices.Sort(expectedNodeIDs)
	slices.Sort(nodeIDs)
	if diff := cmp.Diff(expectedNodeIDs, nodeIDs); diff != "" {
		t.Fatalf("Parts don't list manifests of all hosts (-want +got):\n%s", diff)
	}
}
