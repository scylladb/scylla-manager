// Copyright (C) 2026 ScyllaDB

package backup

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/scylladb/go-log"
	"github.com/scylladb/scylla-manager/backupspec"

	"github.com/scylladb/scylla-manager/v3/pkg/scyllaclient/scyllaclienttest"
	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
	"github.com/scylladb/scylla-manager/v3/swagger/gen/agent/models"
)

// TestMoveManifestMissingTemporary tests that a missing temporary manifest is accepted only when the manifest is already in place.
func TestMoveManifestMissingTemporary(t *testing.T) {
	testCases := []struct {
		name    string
		inPlace bool
	}{
		{name: "manifest in place", inPlace: true},
		{name: "manifest missing", inPlace: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			agent := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if tc.inPlace && strings.HasSuffix(r.URL.Path, "/operations/fileinfo") {
					json.NewEncoder(w).Encode(models.FileInfo{Size: 1})
					return
				}
				// Temporary manifest is never there
				w.WriteHeader(http.StatusNotFound)
				json.NewEncoder(w).Encode(models.ErrorResponse{Status: http.StatusNotFound, Message: "object not found"})
			})
			host, port, closeServer := scyllaclienttest.MakeServer(t, agent)
			defer closeServer()

			w := &worker{
				workerTools: workerTools{
					ClusterID:   uuid.MustRandom(),
					TaskID:      uuid.MustRandom(),
					SnapshotTag: testSnapshotTag,
					Client:      scyllaclienttest.MakeClient(t, host, port),
					Logger:      log.NewDevelopment(),
				},
			}
			hosts := []hostInfo{
				{DC: "dc1", IP: host, ID: "node", Location: backupspec.Location{Provider: backupspec.S3, Path: "bucket"}},
			}

			err := w.MoveManifest(t.Context(), hosts)
			if tc.inPlace && err != nil {
				t.Fatalf("Expected manifest in place to be accepted, got error: %s", err)
			}
			if !tc.inPlace && err == nil {
				t.Fatal("Expected error on missing manifest")
			}
		})
	}
}
