// Copyright (C) 2026 ScyllaDB

package smevent

import (
	"context"

	"github.com/scylladb/go-log"
	"github.com/scylladb/scylla-manager/backupspec"

	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
)

// ManifestDeleted is logged when a node manifest is deleted from the backup location.
type ManifestDeleted struct {
	// ClusterID is the ID of the cluster that the manifest belongs to,
	// so the backed up cluster, not the one used for deleting the manifest.
	// Currently they are always the same.
	ClusterID uuid.UUID
	// ManifestTaskID is the ID of the backup task that created the manifest.
	// It can differ from the task of the run that deleted it,
	// as retention purge also removes manifests of other and deleted tasks.
	ManifestTaskID uuid.UUID
	// RunID is the ID of the backup run that deleted the manifest.
	// It's uuid.Nil when the manifest was deleted with sctool backup delete,
	// which isn't part of any run.
	RunID       uuid.UUID
	SnapshotTag string
	Provider    backupspec.Provider
	Bucket      string
	Path        string
	DC          string
	NodeID      string
}

func (ManifestDeleted) eventType() string {
	return "manifest_deleted"
}

func (ManifestDeleted) eventVersion() int {
	return 1
}

func (e ManifestDeleted) logWith(ctx context.Context, l log.Logger) {
	l.Info(ctx, "Manifest deleted",
		"cluster_id", e.ClusterID,
		"task_id", e.ManifestTaskID,
		"run_id", e.RunID,
		"snapshot_tag", e.SnapshotTag,
		"provider", e.Provider,
		"bucket", e.Bucket,
		"path", e.Path,
		"dc", e.DC,
		"node_id", e.NodeID,
	)
}
