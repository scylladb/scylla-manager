// Copyright (C) 2026 ScyllaDB

package smevent

import (
	"context"

	"github.com/scylladb/go-log"
	"github.com/scylladb/scylla-manager/backupspec"

	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
)

// ManifestUploaded is logged when a node manifest reaches its final location.
type ManifestUploaded struct {
	ClusterID   uuid.UUID
	TaskID      uuid.UUID
	RunID       uuid.UUID
	SnapshotTag string
	Provider    backupspec.Provider
	Bucket      string
	Path        string
	DC          string
	NodeID      string
}

func (ManifestUploaded) eventType() string {
	return "manifest_uploaded"
}

func (ManifestUploaded) eventVersion() int {
	return 1
}

func (e ManifestUploaded) logWith(ctx context.Context, l log.Logger) {
	l.Info(ctx, "Manifest uploaded",
		"cluster_id", e.ClusterID,
		"task_id", e.TaskID,
		"run_id", e.RunID,
		"snapshot_tag", e.SnapshotTag,
		"provider", e.Provider,
		"bucket", e.Bucket,
		"path", e.Path,
		"dc", e.DC,
		"node_id", e.NodeID,
	)
}
