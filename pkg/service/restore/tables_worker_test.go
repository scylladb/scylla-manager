// Copyright (C) 2026 ScyllaDB

package restore

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

func TestUniqueRestoreHostsAcrossLocations(t *testing.T) {
	locations := []LocationInfo{
		{DCHosts: map[string][]string{"dc1": {"10.0.0.1", "10.0.0.2"}}},
		{DCHosts: map[string][]string{"dc2": {"10.0.0.1", "10.0.0.3"}}},
	}
	got := uniqueRestoreHosts(locations)
	want := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	// AllHosts returns hosts in random order, so compare them unordered.
	if diff := cmp.Diff(want, got, cmpopts.SortSlices(func(a, b string) bool { return a < b })); diff != "" {
		t.Fatalf("hosts mismatch (-want +got):\n%s", diff)
	}
}
