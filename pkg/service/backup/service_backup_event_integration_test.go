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

	"github.com/google/go-cmp/cmp"
	"go.uber.org/atomic"

	"github.com/scylladb/scylla-manager/v3/pkg/service/backup"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils/db"
	"github.com/scylladb/scylla-manager/v3/pkg/util/httpx"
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

			got := manifestUploadedPaths(t, h.events.Bytes())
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

func manifestUploadedPaths(t *testing.T, events []byte) []string {
	t.Helper()

	var paths []string
	for line := range bytes.Lines(events) {
		var event struct {
			Type string `json:"sm_event"`
			Path string `json:"path"`
		}
		if err := json.Unmarshal(line, &event); err != nil {
			t.Fatalf("Event %q isn't JSON: %s", line, err)
		}
		if event.Type == "manifest_uploaded" {
			paths = append(paths, event.Path)
		}
	}
	return paths
}
