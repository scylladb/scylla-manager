// Copyright (C) 2026 ScyllaDB

//go:build all || integration

package backup_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/scylladb/scylla-manager/backupspec"
	"go.uber.org/atomic"

	"github.com/scylladb/scylla-manager/v3/pkg/service/backup"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils/db"
	"github.com/scylladb/scylla-manager/v3/pkg/util/httpx"
	"github.com/scylladb/scylla-manager/v3/pkg/util/timeutc"
	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
	"github.com/scylladb/scylla-manager/v3/swagger/gen/agent/models"
)

// TestBackupManifestUploadedEventIntegration tests that manifest_uploaded is logged for every node, right after all manifests were moved.
func TestBackupManifestUploadedEventIntegration(t *testing.T) {
	const (
		testBucket   = "backuptest-event"
		testKeyspace = "backuptest_event"
		testDC       = "dc1"
	)

	location := testBackupLocation(testBucket)
	var (
		session        = CreateScyllaManagerDBSession(t)
		h              = newBackupTestHelper(t, session, defaultConfig(), location, nil)
		clusterSession = CreateSessionAndDropAllKeyspaces(t, h.Client)
		nodes          = len(h.GetHostsFromDC(testDC))
	)
	WriteData(t, clusterSession, testKeyspace, 1)

	testCases := []struct {
		name        string
		description string
		// failOn returns the matcher of requests which fail, nil if the run succeeds.
		failOn       func(t *testing.T) func(req *http.Request) bool
		failInStage  backup.Stage
		expectEvents bool
	}{
		{
			name:         "successful run",
			description:  "Events are logged for manifests of all nodes",
			expectEvents: true,
		},
		{
			name:        "manifest move fails",
			description: "No event is logged, as manifest move is rolled back",
			failOn: func(t *testing.T) func(req *http.Request) bool {
				return nthManifestMoveMatcher(t, nodes)
			},
			failInStage: backup.StageMoveManifest,
		},
		{
			name:         "purge fails",
			description:  "Events are logged right after manifests were moved, even if the run fails later",
			failOn:       manifestListMatcher,
			failInStage:  backup.StagePurge,
			expectEvents: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Log(tc.description)

			h := newBackupTestHelper(t, session, defaultConfig(), location, nil)
			target := defaultTestTarget(location, testKeyspace, testDC, 3)
			if err := h.service.InitTarget(t.Context(), h.ClusterID, &target); err != nil {
				t.Fatal(err)
			}
			if tc.failOn != nil {
				Printf("Given: backup fails in stage %s", tc.failInStage)
				h.setInterceptorFailOn(tc.failOn(t))
			}

			Print("When: run backup")
			err := h.service.Backup(t.Context(), h.ClusterID, h.TaskID, h.RunID, target)
			h.Hrt.SetInterceptor(nil)
			if tc.failOn == nil {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				h.assertRunFailedInStage(t, err, tc.failInStage)
			}

			got := eventPaths(loggedEvents(t, h.events.Bytes(), "manifest_uploaded"))
			if !tc.expectEvents {
				Print("Then: no event is logged")
				if len(got) != 0 {
					t.Fatalf("Expected no events, got %v", got)
				}
				return
			}

			Print("Then: an event is logged for each node manifest in the backup location")
			h.assertManifestUploadedEvents(t, got, nodes)
		})
	}
}

// TestBackupManifestDeletedEventIntegration tests that manifest_deleted is logged for every manifest deleted
// by retention purge (also in purge-only runs) and by sctool backup delete, with the task that created the manifest
// and the run that deleted it. It's not logged for temporary manifests, nor for manifests whose deletion failed.
func TestBackupManifestDeletedEventIntegration(t *testing.T) {
	const (
		testBucket   = "backuptest-event-deleted"
		testKeyspace = "backuptest_event_deleted"
		testDC       = "dc1"
	)

	location := testBackupLocation(testBucket)
	var (
		session        = CreateScyllaManagerDBSession(t)
		h              = newBackupTestHelper(t, session, defaultConfig(), location, nil)
		clusterSession = CreateSessionAndDropAllKeyspaces(t, h.Client)
		nodes          = len(h.GetHostsFromDC(testDC))
		deletedTaskID  = uuid.MustRandom()
	)
	WriteData(t, clusterSession, testKeyspace, 1)

	// retentionTarget returns the initialized target keeping the given number of the last snapshots of h.TaskID.
	retentionTarget := func(t *testing.T, h *backupTestHelper, retention int) backup.Target {
		t.Helper()

		target := defaultTestTarget(location, testKeyspace, testDC, retention)
		target.RetentionMap = backup.RetentionMap{h.TaskID: {Retention: retention}}
		if err := h.service.InitTarget(t.Context(), h.ClusterID, &target); err != nil {
			t.Fatal(err)
		}
		return target
	}
	// runBackup runs a successful backup of h.TaskID with a new run ID.
	runBackup := func(t *testing.T, h *backupTestHelper, target backup.Target) {
		t.Helper()

		if err := h.service.Backup(t.Context(), h.ClusterID, h.TaskID, uuid.NewTime(), target); err != nil {
			t.Fatal(err)
		}
	}
	// runBackupWithRetention is the action of the most of the test cases: backup run with h.RunID.
	runBackupWithRetention := func(retention int) func(t *testing.T, h *backupTestHelper) (uuid.UUID, error) {
		return func(t *testing.T, h *backupTestHelper) (uuid.UUID, error) {
			Printf("When: run backup with retention %d", retention)
			return h.RunID, h.service.Backup(t.Context(), h.ClusterID, h.TaskID, h.RunID, retentionTarget(t, h, retention))
		}
	}
	// addManifestCopy adds a copy of a manifest in the backup location changed by f.
	addManifestCopy := func(t *testing.T, h *backupTestHelper, f func(m backupspec.ManifestInfoWithContent)) {
		t.Helper()

		manifests, _, _, _ := h.listS3Files()
		if len(manifests) == 0 {
			t.Fatal("Expected manifests in the backup location")
		}
		h.tamperWithManifest(t.Context(), manifests[0], func(m backupspec.ManifestInfoWithContent) bool {
			f(m)
			return true
		})
	}

	testCases := []struct {
		name        string
		description string
		// given prepares the backup location for the action.
		given func(t *testing.T, h *backupTestHelper)
		// when performs the action deleting manifests and returns its run ID.
		// Backup runs use h.RunID.
		when func(t *testing.T, h *backupTestHelper) (runID uuid.UUID, err error)
		// failInStage is the stage in which the backup run fails, empty if the action succeeds.
		failInStage backup.Stage
		// deleted is the number of regular manifests deleted by the action.
		deleted int
		// taskID is the task of the deleted manifests, h.TaskID if uuid.Nil.
		taskID uuid.UUID
	}{
		{
			name:        "retention purge",
			description: "Events are logged for manifests of the snapshot purged by retention",
			given: func(t *testing.T, h *backupTestHelper) {
				Print("Given: backup with retention 1")
				runBackup(t, h, retentionTarget(t, h, 1))
			},
			when:    runBackupWithRetention(1),
			deleted: nodes,
		},
		{
			name:        "purge-only run",
			description: "Events are logged for manifests of the snapshot purged by purge-only run",
			given: func(t *testing.T, h *backupTestHelper) {
				Print("Given: two backups with retention 2")
				target := retentionTarget(t, h, 2)
				runBackup(t, h, target)
				runBackup(t, h, target)
			},
			when: func(t *testing.T, h *backupTestHelper) (uuid.UUID, error) {
				Print("When: run purge-only backup with retention 1")
				target := retentionTarget(t, h, 1)
				target.PurgeOnly = true
				return h.RunID, h.service.Backup(t.Context(), h.ClusterID, h.TaskID, h.RunID, target)
			},
			deleted: nodes,
		},
		{
			name:        "manifest of deleted task",
			description: "Event is logged with the task which created the manifest, not the task of the run",
			given: func(t *testing.T, h *backupTestHelper) {
				Print("Given: backup with retention 3")
				runBackup(t, h, retentionTarget(t, h, 3))
				Print("And: year old manifest of deleted task")
				addManifestCopy(t, h, func(m backupspec.ManifestInfoWithContent) {
					m.TaskID = deletedTaskID
					m.SnapshotTag = backupspec.SnapshotTagAt(timeutc.Now().AddDate(-1, 0, 0))
				})
			},
			when:    runBackupWithRetention(3),
			deleted: 1,
			taskID:  deletedTaskID,
		},
		{
			name:        "temporary manifest",
			description: "No event is logged for temporary manifest, as manifest_uploaded is never logged for it",
			given: func(t *testing.T, h *backupTestHelper) {
				Print("Given: backup with retention 3")
				runBackup(t, h, retentionTarget(t, h, 3))
				Print("And: unshadowed temporary manifest of another node and snapshot")
				addManifestCopy(t, h, func(m backupspec.ManifestInfoWithContent) {
					m.NodeID = uuid.MustRandom().String()
					// Distinct snapshot tag, so that only the temporary manifest is purged
					m.SnapshotTag = backupspec.SnapshotTagAt(timeutc.Now().Add(-time.Hour))
					m.Temporary = true
				})
				all, _, _, _ := h.listS3Files()
				if _, temporary := splitManifests(all); len(temporary) != 1 {
					t.Fatalf("Expected 1 temporary manifest, got %v", temporary)
				}
			},
			when: runBackupWithRetention(3),
		},
		{
			name:        "manifest delete fails",
			description: "No event is logged for manifest which wasn't deleted, the run still succeeds",
			given: func(t *testing.T, h *backupTestHelper) {
				Print("Given: backup with retention 1")
				runBackup(t, h, retentionTarget(t, h, 1))
				Print("And: delete of one manifest fails")
				h.setInterceptorFailOn(firstManifestDeleteMatcher(t))
			},
			when:    runBackupWithRetention(1),
			deleted: nodes - 1,
		},
		{
			name:        "data files delete fails",
			description: "No event is logged, as manifests are deleted only after their data files",
			given: func(t *testing.T, h *backupTestHelper) {
				Print("Given: backup with retention 1")
				runBackup(t, h, retentionTarget(t, h, 1))
				Print("And: delete of data files fails")
				h.setInterceptorFailOn(dataFilesDeleteMatcher(t))
			},
			when:        runBackupWithRetention(1),
			failInStage: backup.StagePurge,
		},
		{
			name:        "sctool backup delete",
			description: "Events are logged for manifests of the deleted snapshot, with nil run ID",
			given: func(t *testing.T, h *backupTestHelper) {
				Print("Given: backup")
				runBackup(t, h, retentionTarget(t, h, 1))
			},
			when: func(t *testing.T, h *backupTestHelper) (uuid.UUID, error) {
				Print("When: delete the snapshot")
				tags := taskTags(t, t.Context(), h, h.TaskID)
				if tags.Size() != 1 {
					t.Fatalf("Expected a single snapshot, got %v", tags.List())
				}
				// Deleting a snapshot isn't part of any run
				return uuid.Nil, h.service.DeleteSnapshot(t.Context(), h.ClusterID, []backupspec.Location{h.location}, tags.List())
			},
			deleted: nodes,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Log(tc.description)

			h := newBackupTestHelper(t, session, defaultConfig(), location, nil)
			tc.given(t, h)

			allBefore, _, _, _ := h.listS3Files()
			before, _ := splitManifests(allBefore)
			eventsBefore := len(h.events.Bytes())

			runID, err := tc.when(t, h)
			h.Hrt.SetInterceptor(nil)
			if tc.failInStage == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				h.assertRunFailedInStage(t, err, tc.failInStage)
			}

			allAfter, _, _, _ := h.listS3Files()
			after, temporary := splitManifests(allAfter)
			deleted := slices.DeleteFunc(before, func(m string) bool {
				return slices.Contains(after, m)
			})
			Printf("Then: %d manifests are deleted", tc.deleted)
			if len(deleted) != tc.deleted {
				t.Fatalf("Expected %d deleted manifests, got %v", tc.deleted, deleted)
			}

			Print("And: an event is logged for each deleted manifest")
			taskID := tc.taskID
			if taskID == uuid.Nil {
				taskID = h.TaskID
			}
			expected := make([]loggedEvent, 0, len(deleted))
			for _, m := range deleted {
				expected = append(expected, loggedEvent{Path: m, TaskID: taskID.String(), RunID: runID.String()})
			}
			got := loggedEvents(t, h.events.Bytes()[eventsBefore:], "manifest_deleted")
			byPath := func(a, b loggedEvent) int { return strings.Compare(a.Path, b.Path) }
			slices.SortFunc(expected, byPath)
			slices.SortFunc(got, byPath)
			if diff := cmp.Diff(expected, got, cmpopts.EquateEmpty()); diff != "" {
				t.Fatalf("Events differ from deleted manifests (-want +got):\n%s", diff)
			}

			Print("And: no temporary manifest is left")
			if len(temporary) != 0 {
				t.Fatalf("Expected no temporary manifests, got %v", temporary)
			}
		})
	}
}

// firstManifestDeleteMatcher matches the first delete of a regular manifest.
func firstManifestDeleteMatcher(t *testing.T) func(req *http.Request) bool {
	deletes := atomic.NewInt64(0)
	return func(req *http.Request) bool {
		if req.URL.Path != "/agent/rclone/operations/deletefile" {
			return false
		}
		var opts models.RemotePath
		decodeReqBody(t, req, &opts)
		return strings.HasPrefix(opts.Remote, "backup/meta/") &&
			!strings.HasSuffix(opts.Remote, backupspec.TempFileExt) &&
			deletes.Inc() == 1
	}
}

// dataFilesDeleteMatcher matches deletes of data files from the backup location.
// Deletes of local snapshot files (e.g. in the deduplicate stage) are not matched.
func dataFilesDeleteMatcher(t *testing.T) func(req *http.Request) bool {
	return func(req *http.Request) bool {
		if req.URL.Path != "/agent/rclone/operations/deletepaths" {
			return false
		}
		var opts models.DeletePathsOptions
		decodeReqBody(t, req, &opts)
		return strings.HasPrefix(opts.Remote, "backup/sst/")
	}
}

// nthManifestMoveMatcher matches the n-th move of a manifest to its final location.
func nthManifestMoveMatcher(t *testing.T, n int) func(req *http.Request) bool {
	moves := atomic.NewInt64(0)
	return func(req *http.Request) bool {
		if req.URL.Path != "/agent/rclone/operations/movefile" {
			return false
		}
		var opts models.MoveOrCopyFileOptions
		decodeReqBody(t, req, &opts)
		return strings.HasPrefix(opts.DstRemote, "backup/meta/") && moves.Inc() == int64(n)
	}
}

// manifestListMatcher matches listing of manifests, which is the first request of the purge stage.
func manifestListMatcher(t *testing.T) func(req *http.Request) bool {
	return func(req *http.Request) bool {
		if req.URL.Path != "/agent/rclone/operations/list" {
			return false
		}
		var opts models.ListOptions
		decodeReqBody(t, req, &opts)
		return opts.Remote != nil && strings.HasPrefix(*opts.Remote, "backup/meta/")
	}
}

// setInterceptorFailOn makes matching requests fail with an agent error, which the client doesn't retry.
func (h *backupTestHelper) setInterceptorFailOn(match func(req *http.Request) bool) {
	h.Hrt.SetInterceptor(httpx.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if match(req) {
			return httpx.MakeAgentErrorResponse(req, http.StatusBadRequest, "explicit failure"), nil
		}
		return nil, nil
	}))
}

func (h *backupTestHelper) assertRunFailedInStage(t *testing.T, err error, stage backup.Stage) {
	t.Helper()

	if err == nil {
		t.Fatal("Expected backup to fail")
	}
	run, err := h.service.GetRun(t.Context(), h.ClusterID, h.TaskID, h.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Stage != stage {
		t.Fatalf("Expected backup to fail in stage %s, got %s", stage, run.Stage)
	}
}

// assertManifestUploadedEvents checks that there is one event per node, for exactly the manifests in the backup location.
func (h *backupTestHelper) assertManifestUploadedEvents(t *testing.T, eventPaths []string, nodes int) {
	t.Helper()

	manifests, _, _, _ := h.listS3Files()
	expected, _ := splitManifests(manifests)
	got := slices.Sorted(slices.Values(eventPaths))
	slices.Sort(expected)
	if len(got) != nodes {
		t.Fatalf("Expected %d events, got %v", nodes, got)
	}
	if diff := cmp.Diff(expected, got); diff != "" {
		t.Fatalf("Event paths differ from manifests in backup location (-want +got):\n%s", diff)
	}
}

// loggedEvent contains the fields of a logged event which are checked by tests.
type loggedEvent struct {
	Path   string `json:"path"`
	TaskID string `json:"task_id"`
	RunID  string `json:"run_id"`
}

// loggedEvents returns logged events of the given type, it fails if any logged event isn't JSON.
func loggedEvents(t *testing.T, events []byte, eventType string) []loggedEvent {
	t.Helper()

	var out []loggedEvent
	for line := range bytes.Lines(events) {
		var event struct {
			Type string `json:"sm_event"`
			loggedEvent
		}
		if err := json.Unmarshal(line, &event); err != nil {
			t.Fatalf("Event %q isn't JSON: %s", line, err)
		}
		if event.Type == eventType {
			out = append(out, event.loggedEvent)
		}
	}
	return out
}

func eventPaths(events []loggedEvent) []string {
	paths := make([]string, 0, len(events))
	for _, e := range events {
		paths = append(paths, e.Path)
	}
	return paths
}
