// Copyright (C) 2026 ScyllaDB

// Package smevent defines Scylla Manager events, structured JSON log lines meant to be consumed programmatically.
package smevent

import (
	"context"

	"github.com/scylladb/go-log"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

const (
	typeKey    = "sm_event"
	versionKey = "sm_event_version"
)

// Config specifies events configuration options.
type Config struct {
	Enabled bool `yaml:"enabled"`
}

func DefaultConfig() Config {
	return Config{}
}

// Event is implemented only by event types defined in this package.
type Event interface {
	eventType() string
	eventVersion() int
	logWith(ctx context.Context, l log.Logger)
}

// EventLogger is the only way to log events defined in this package.
type EventLogger log.Logger

// NopEventLogger discards all events.
var NopEventLogger = EventLogger(log.NopLogger)

// NewEventLogger returns an event logger, writing to stderr, independent of the main logger configuration.
func NewEventLogger(c Config) (EventLogger, error) {
	if !c.Enabled {
		return NopEventLogger, nil
	}
	l, err := log.NewProduction(log.Config{
		Mode:     log.StderrMode,
		Level:    zap.NewAtomicLevelAt(zapcore.InfoLevel),
		Encoding: log.JSONEncoding,
	})
	return EventLogger(l), err
}

// LogEvent logs e tagged with its type and version.
func (l EventLogger) LogEvent(ctx context.Context, e Event) {
	e.logWith(ctx, log.Logger(l).With(typeKey, e.eventType(), versionKey, e.eventVersion()))
}
