// Copyright (C) 2026 ScyllaDB

// Package smevent defines Scylla Manager events, structured JSON log lines meant to be consumed programmatically.
package smevent

// Config specifies events configuration options.
type Config struct {
	Enabled bool `yaml:"enabled"`
}

func DefaultConfig() Config {
	return Config{}
}
