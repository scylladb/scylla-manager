// Copyright (C) 2026 ScyllaDB

//go:build all || integration

package backup_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/scylladb/go-log"
	"github.com/scylladb/gocqlx/v2"
	"github.com/scylladb/scylla-manager/backupspec"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/scylladb/scylla-manager/v3/pkg/service/backup"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils/db"
	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
)

// backupCompletedEvent mirrors a version 1 backup_completed log entry.
type backupCompletedEvent struct {
	Event   string `json:"sm_event"`
	Version int    `json:"sm_event_version"`
	Payload struct {
		Part        int    `json:"part"`
		Parts       int    `json:"parts"`
		ClusterID   string `json:"cluster_id"`
		ClusterName string `json:"cluster_name"`
		TaskID      string `json:"task_id"`
		RunID       string `json:"run_id"`
		SnapshotTag string `json:"snapshot_tag"`
		Manifests   []struct {
			Provider string `json:"provider"`
			Bucket   string `json:"bucket"`
			DC       string `json:"dc"`
			NodeID   string `json:"node_id"`
			Path     string `json:"path"`
		} `json:"manifests"`
	} `json:"event"`
}

// TestBackupCompletedEventIntegration tests that a successful backup run logs a single backup_completed
// event listing all manifests of the snapshot, and that failed, paused and purge only runs don't log it.
func TestBackupCompletedEventIntegration(t *testing.T) {
	const (
		testBucket   = "backuptest-event"
		testKeyspace = "backuptest_event"
	)

	location := testBackupLocation(testBucket)
	config := defaultConfig()

	var (
		session        = CreateScyllaManagerDBSession(t)
		h              = newBackupTestHelper(t, session, config, location, nil)
		clusterSession = CreateSessionAndDropAllKeyspaces(t, h.Client)
	)
	WriteData(t, clusterSession, testKeyspace, 1)

	testCases := []struct {
		name           string
		description    string
		purgeOnly      bool
		pauseInUpload  bool
		failInSnapshot bool
		expectEvent    bool
	}{
		{
			name:        "successful run",
			description: "Event lists manifests of all backed up nodes",
			expectEvent: true,
		},
		{
			name:          "run resumed after pause in upload",
			description:   "Paused run doesn't log event, while the run resuming it does",
			pauseInUpload: true,
			expectEvent:   true,
		},
		{
			name:           "failed run",
			description:    "Run failing in the snapshot stage doesn't log event",
			failInSnapshot: true,
			expectEvent:    false,
		},
		{
			name:        "purge only run",
			description: "Run which doesn't create a new snapshot doesn't log event",
			purgeOnly:   true,
			expectEvent: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Log(tc.description)

			h, logPath := newLogSavingBackupTestHelper(t, session, config, location)
			target := defaultTestTarget(location, testKeyspace, "dc1", 3)
			target.Continue = true
			target.PurgeOnly = tc.purgeOnly
			if err := h.service.InitTarget(t.Context(), h.ClusterID, &target); err != nil {
				t.Fatal(err)
			}

			runID := h.RunID
			if tc.pauseInUpload {
				Print("Given: backup paused in upload")
				uploadJobs := pathPrefixMatcher("/task_manager/wait_task", "/agent/rclone/job/progress")
				h.pauseBackup(t, runID, target, onAllHostsMatcher(len(h.GetHostsFromDC("dc1")), uploadJobs))
				runID = uuid.NewTime()
			}
			if tc.failInSnapshot {
				Print("Given: snapshot fails on a host")
				h.setInterceptorBlockPathOnFirstHost("/storage_service/snapshots")
			}

			Print("When: run backup")
			err := h.service.Backup(t.Context(), h.ClusterID, h.TaskID, runID, target)
			if tc.failInSnapshot && err == nil {
				t.Fatal("Expected backup to fail")
			}
			if !tc.failInSnapshot && err != nil {
				t.Fatal(err)
			}

			Print("Then: backup_completed event is logged only by successful run")
			got := readBackupCompletedEvents(t, logPath)
			if !tc.expectEvent {
				if len(got) != 0 {
					t.Fatalf("Expected no events, got %+v", got)
				}
				return
			}
			if len(got) != 1 {
				t.Fatalf("Expected 1 event, got %+v", got)
			}

			Print("And: event describes backup run and its manifests")
			h.assertBackupCompletedEvent(t, got[0], runID)
		})
	}
}

// newLogSavingBackupTestHelper returns a backup test helper which logs as usual
// and also writes JSON log entries to a file, and the path of that file.
func newLogSavingBackupTestHelper(t *testing.T, session gocqlx.Session, config backup.Config, location backupspec.Location) (*backupTestHelper, string) {
	t.Helper()

	logPath := filepath.Join(t.TempDir(), "backup.log")
	jsonConfig := zap.NewProductionConfig()
	jsonConfig.Level = zap.NewAtomicLevelAt(zapcore.InfoLevel)
	jsonConfig.OutputPaths = []string{logPath}
	jsonConfig.Sampling = nil
	jsonLogger, err := jsonConfig.Build()
	if err != nil {
		t.Fatal(err)
	}
	logger := log.NewDevelopmentWithLevel(zapcore.InfoLevel).WithOptions(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
		return zapcore.NewTee(core, jsonLogger.Core())
	}))
	return newBackupTestHelperWithLogger(t, session, config, location, nil, "", "", logger), logPath
}

// readBackupCompletedEvents returns backup_completed events from the JSON log file.
// It also checks that each event log line leaves room for a max size payload.
func readBackupCompletedEvents(t *testing.T, logPath string) []backupCompletedEvent {
	t.Helper()

	logs, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	var events []backupCompletedEvent
	decoder := json.NewDecoder(bytes.NewReader(logs))
	for decoder.More() {
		var line json.RawMessage
		if err := decoder.Decode(&line); err != nil {
			t.Fatal(err)
		}
		var loggedEvent backupCompletedEvent
		if err := json.Unmarshal(line, &loggedEvent); err != nil {
			t.Fatal(err)
		}
		if loggedEvent.Event == "" {
			continue
		}
		var payload struct {
			Event json.RawMessage `json:"event"`
		}
		if err := json.Unmarshal(line, &payload); err != nil {
			t.Fatal(err)
		}
		// Default journald LineMax, longer log lines are split by journald
		const journaldLineMax = 48 * 1024
		if size := len(line) - len(payload.Event) + backup.EventMaxSize; size >= journaldLineMax {
			t.Errorf("Log line with the max size event payload has %d bytes, expected less than %d", size, journaldLineMax)
		}
		events = append(events, loggedEvent)
	}
	return events
}

// assertBackupCompletedEvent checks that event describes the backup run
// and lists exactly the manifests present in the backup location.
func (h *backupTestHelper) assertBackupCompletedEvent(t *testing.T, loggedEvent backupCompletedEvent, runID uuid.UUID) {
	t.Helper()

	run, err := h.service.GetRun(t.Context(), h.ClusterID, h.TaskID, runID)
	if err != nil {
		t.Fatal(err)
	}
	payload := loggedEvent.Payload
	if loggedEvent.Event != "backup_completed" || loggedEvent.Version != 1 || payload.Part != 1 || payload.Parts != 1 {
		t.Errorf("Unexpected event type, version or part: %+v", loggedEvent)
	}
	if payload.ClusterID != h.ClusterID.String() || payload.ClusterName != "test_cluster" || payload.TaskID != h.TaskID.String() ||
		payload.RunID != runID.String() || payload.SnapshotTag != run.SnapshotTag {
		t.Errorf("Event %+v doesn't describe run %+v", loggedEvent, run)
	}

	manifests, _, _, _ := h.listS3Files()
	expected, _ := splitManifests(manifests)
	var got []string
	for _, manifest := range payload.Manifests {
		if manifest.Provider != string(h.location.Provider) || manifest.Bucket != h.location.Path {
			t.Errorf("Manifest %+v isn't in backup location %s", manifest, h.location)
		}
		got = append(got, manifest.Path)
	}
	slices.Sort(expected)
	slices.Sort(got)
	if diff := cmp.Diff(expected, got); diff != "" {
		t.Fatalf("Event manifests differ from manifests in backup location (-want +got):\n%s", diff)
	}
}
