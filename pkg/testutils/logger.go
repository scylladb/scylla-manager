// Copyright (C) 2026 ScyllaDB

package testutils

import (
	"bytes"
	"sync"

	"github.com/scylladb/go-log"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// LockedBuffer is a buffer safe for concurrent writes and reads.
type LockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *LockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// Sync implements zapcore.WriteSyncer.
func (b *LockedBuffer) Sync() error {
	return nil
}

// Bytes returns a copy of the buffer contents.
func (b *LockedBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

func (b *LockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// NewBufferLogger returns a logger writing JSON lines with only the message and fields of each entry to the returned buffer.
func NewBufferLogger() (log.Logger, *LockedBuffer) {
	out := &LockedBuffer{}
	encoder := zapcore.NewJSONEncoder(zapcore.EncoderConfig{MessageKey: "M", LineEnding: zapcore.DefaultLineEnding})
	core := zapcore.NewCore(encoder, out, zapcore.InfoLevel)
	return log.NewLogger(zap.New(core)), out
}
