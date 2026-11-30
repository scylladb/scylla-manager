// Copyright (C) 2026 ScyllaDB

package backup

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"

	"github.com/pkg/errors"
	"github.com/scylladb/scylla-manager/backupspec"

	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
)

// eventMarkerKey is the log field which marks a log entry as an event.
// Its value is the event type (currently only "backup_completed").
const eventMarkerKey = "sm_event"

// eventVersionKey is the log field holding the payload version.
// Each event type is versioned separately.
const eventVersionKey = "sm_event_version"

// eventPayloadKey is the log field holding the event payload.
const eventPayloadKey = "event"

const (
	eventBackupCompleted        = "backup_completed"
	eventBackupCompletedVersion = 1
)

// eventMaxSize limits the encoded size of an event payload, leaving 16K for the rest
// of the log line below journald's default line limit (48K).
const eventMaxSize = 32 * 1024

// backupCompletedEvent is the payload of the backup_completed event in version eventBackupCompletedVersion (currently 1).
type backupCompletedEvent struct {
	Part        int           `json:"part"`
	Parts       int           `json:"parts"`
	ClusterID   uuid.UUID     `json:"cluster_id"`
	ClusterName string        `json:"cluster_name"`
	TaskID      uuid.UUID     `json:"task_id"`
	RunID       uuid.UUID     `json:"run_id"`
	SnapshotTag string        `json:"snapshot_tag"`
	Manifests   []manifestRef `json:"manifests"`
}

// manifestRef points to the manifest file of a single node in the backup location.
type manifestRef struct {
	Provider backupspec.Provider `json:"provider"`
	Bucket   string              `json:"bucket"`
	DC       string              `json:"dc"`
	NodeID   string              `json:"node_id"`
	Path     string              `json:"path"`
}

// logBackupCompleted logs the backup_completed event listing manifests of all hosts.
func (w *worker) logBackupCompleted(ctx context.Context, hosts []hostInfo) {
	parts, err := newBackupCompletedEvents(w.ClusterID, w.ClusterName, w.TaskID, w.RunID, w.SnapshotTag, hosts)
	if err != nil {
		w.Logger.Error(ctx, "Failed to log backup completed event", "error", err)
		return
	}
	for _, part := range parts {
		w.Logger.Info(ctx, "Backup completed",
			eventMarkerKey, eventBackupCompleted,
			eventVersionKey, eventBackupCompletedVersion,
			eventPayloadKey, part,
		)
	}
}

// newBackupCompletedEvents returns the backup_completed event listing manifests of all hosts,
// split into parts which fit into a single log line.
func newBackupCompletedEvents(clusterID uuid.UUID, clusterName string, taskID, runID uuid.UUID,
	snapshotTag string, hosts []hostInfo,
) ([]backupCompletedEvent, error) {
	backupCompleted := backupCompletedEvent{
		ClusterID:   clusterID,
		ClusterName: clusterName,
		TaskID:      taskID,
		RunID:       runID,
		SnapshotTag: snapshotTag,
		Manifests:   make([]manifestRef, 0, len(hosts)),
	}
	for i := range hosts {
		host := &hosts[i]
		backupCompleted.Manifests = append(backupCompleted.Manifests, manifestRef{
			Provider: host.Location.Provider,
			Bucket:   host.Location.Path,
			DC:       host.DC,
			NodeID:   host.ID,
			Path:     backupspec.RemoteManifestFile(clusterID, taskID, snapshotTag, host.DC, host.ID),
		})
	}
	slices.SortFunc(backupCompleted.Manifests, func(a, b manifestRef) int {
		return cmp.Or(cmp.Compare(a.DC, b.DC), cmp.Compare(a.NodeID, b.NodeID))
	})
	return splitBackupCompletedEvent(backupCompleted)
}

// splitBackupCompletedEvent splits backupCompleted into parts, each listing a consecutive range
// of its manifests, so that the JSON encoded size of each part doesn't exceed eventMaxSize.
func splitBackupCompletedEvent(backupCompleted backupCompletedEvent) ([]backupCompletedEvent, error) {
	withoutManifests := backupCompleted
	// Part and Parts can't be greater (and have longer representations) than the number of manifests
	withoutManifests.Part, withoutManifests.Parts = len(backupCompleted.Manifests), len(backupCompleted.Manifests)
	withoutManifests.Manifests = []manifestRef{}
	marshaledWithoutManifests, err := json.Marshal(withoutManifests)
	if err != nil {
		return nil, errors.Wrap(err, "marshal event")
	}
	maxManifestsSize := eventMaxSize - len(marshaledWithoutManifests)

	var (
		groups           [][]manifestRef
		currentGroup     []manifestRef
		currentGroupSize int
	)
	for _, manifest := range backupCompleted.Manifests {
		marshaledManifest, err := json.Marshal(manifest)
		if err != nil {
			return nil, errors.Wrap(err, "marshal manifest reference")
		}
		marshaledSize := len(marshaledManifest) + len(",")
		if len(currentGroup) > 0 && currentGroupSize+marshaledSize > maxManifestsSize {
			groups = append(groups, currentGroup)
			currentGroup, currentGroupSize = nil, 0
		}
		currentGroup = append(currentGroup, manifest)
		currentGroupSize += marshaledSize
	}
	groups = append(groups, currentGroup)

	parts := make([]backupCompletedEvent, len(groups))
	for i, group := range groups {
		parts[i] = backupCompleted
		parts[i].Part = i + 1
		parts[i].Parts = len(groups)
		parts[i].Manifests = group
	}
	return parts, nil
}
