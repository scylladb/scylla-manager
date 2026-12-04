// Copyright (C) 2026 ScyllaDB

package smevent

import (
	"context"
	"testing"

	"github.com/scylladb/go-log"

	"github.com/scylladb/scylla-manager/v3/pkg/testutils"
)

type testEvent struct {
	Field string
}

func (testEvent) eventType() string {
	return "test_event"
}

func (testEvent) eventVersion() int {
	return 2
}

func (e testEvent) logWith(ctx context.Context, l log.Logger) {
	l.Info(ctx, "Test event", "field", e.Field)
}

// TestLogEvent tests that each event is logged as a single JSON line with its type and version followed by its fields.
func TestLogEvent(t *testing.T) {
	l, out := testutils.NewBufferLogger()
	logger := EventLogger(l)

	logger.LogEvent(t.Context(), testEvent{Field: "value"})
	logger.LogEvent(t.Context(), testEvent{Field: "other value"})

	expected := `{"M":"Test event","sm_event":"test_event","sm_event_version":2,"field":"value"}
{"M":"Test event","sm_event":"test_event","sm_event_version":2,"field":"other value"}
`
	if out.String() != expected {
		t.Fatalf("Expected log lines:\n%s\ngot:\n%s", expected, out)
	}
}

// TestNewEventLoggerDisabled tests that disabled event logger (the default) doesn't log anything.
func TestNewEventLoggerDisabled(t *testing.T) {
	logger, err := NewEventLogger(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	if log.BaseOf(log.Logger(logger)) != nil {
		t.Fatal("Expected no-op event logger")
	}
}
