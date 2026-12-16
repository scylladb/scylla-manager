// Copyright (C) 2026 ScyllaDB

package backup

import (
	"context"

	"github.com/scylladb/scylla-manager/backupspec"

	"github.com/scylladb/scylla-manager/v3/pkg/smevent"
	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
)

func (w *worker) logManifestsUploaded(ctx context.Context, hosts []hostInfo) {
	events := manifestUploadedEvents(w.ClusterID, w.TaskID, w.RunID, w.SnapshotTag, hosts)
	for i := range events {
		w.EventLogger.LogEvent(ctx, events[i])
	}
}

func manifestUploadedEvents(clusterID, taskID, runID uuid.UUID, snapshotTag string, hosts []hostInfo) []smevent.ManifestUploaded {
	events := make([]smevent.ManifestUploaded, 0, len(hosts))
	for i := range hosts {
		h := &hosts[i]
		events = append(events, smevent.ManifestUploaded{
			ClusterID:   clusterID,
			TaskID:      taskID,
			RunID:       runID,
			SnapshotTag: snapshotTag,
			Provider:    h.Location.Provider,
			Bucket:      h.Location.Path,
			Path:        backupspec.RemoteManifestFile(clusterID, taskID, snapshotTag, h.DC, h.ID),
			DC:          h.DC,
			NodeID:      h.ID,
		})
	}
	return events
}

// logManifestDeleted logs the manifest_deleted event for a deleted manifest.
// Temporary manifests are skipped, as manifest_uploaded is never logged for them.
func logManifestDeleted(ctx context.Context, l smevent.EventLogger, runID uuid.UUID, m *backupspec.ManifestInfo) {
	if m.Temporary {
		return
	}
	l.LogEvent(ctx, manifestDeletedEvent(runID, m))
}

// manifestDeletedEvent describes the deleted manifest itself, so ManifestTaskID is the task that created it.
func manifestDeletedEvent(runID uuid.UUID, m *backupspec.ManifestInfo) smevent.ManifestDeleted {
	return smevent.ManifestDeleted{
		ClusterID:      m.ClusterID,
		ManifestTaskID: m.TaskID,
		RunID:          runID,
		SnapshotTag:    m.SnapshotTag,
		Provider:       m.Location.Provider,
		Bucket:         m.Location.Path,
		Path:           m.Path(),
		DC:             m.DC,
		NodeID:         m.NodeID,
	}
}
