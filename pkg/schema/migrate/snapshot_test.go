// Copyright (C) 2026 ScyllaDB

package migrate

import (
	"io/fs"
	"testing"

	"github.com/scylladb/gocqlx/v2/migrate"
	"github.com/scylladb/scylla-manager/v3/schema"
	"github.com/scylladb/scylla-manager/v3/schema/snapshot"
)

// Fresh installs apply schema.cql and skip callbacks of migrations up to snapshot.Version.
func TestNoNewCallbacksBeforeSnapshotVersion(t *testing.T) {
	names, err := fs.Glob(schema.Files, "*.cql")
	if err != nil {
		t.Fatal(err)
	}
	got := 0
	for _, name := range names {
		if name > snapshot.Version {
			continue
		}
		for _, ev := range []migrate.CallbackEvent{migrate.BeforeMigration, migrate.AfterMigration} {
			if reg.Find(ev, name) != nil {
				got++
			}
		}
	}
	// Existing ones only rewrite rows, a fresh keyspace has none.
	if want := 8; got != want {
		t.Fatalf("got %d callbacks up to %s, want %d: fresh installs skip them, register on a newer migration", got, snapshot.Version, want)
	}
}
