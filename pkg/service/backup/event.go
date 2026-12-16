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
