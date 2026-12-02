// Copyright © 2026 Fazlul Shahriar. All rights reserved.
// Use of this source code is governed by the MIT License
// that can be found in the LICENSE file.

package acmeclient

import (
	"bufio"
	"encoding/json"
	"io"
	"log/slog"
	"time"

	acp "github.com/coder/acp-go-sdk"
)

const (
	// maxUnhandledUpdates bounds the session/update notifications that have
	// been handed to the ACP connection but not yet passed to SessionUpdate.
	// It must stay well below the SDK's notification queue capacity (1024),
	// which closes the connection when it fills up.
	maxUnhandledUpdates = 256

	// updateStallTimeout is how long the reader waits for a free slot before
	// letting a notification through anyway.  It only matters if a slot is
	// never released, e.g. because the SDK rejected a malformed update without
	// calling SessionUpdate.
	updateStallTimeout = 2 * time.Second
)

// updateThrottle applies backpressure to the agent's output.
//
// The ACP connection reads the agent's messages as fast as it can and queues
// notifications for a single goroutine that decodes them and calls
// SessionUpdate.  When the agent sends a large burst, such as the transcript
// replay on session/load, the reader outruns that goroutine and the SDK
// drops the connection once its fixed-size queue is full.  updateThrottle sits
// between the agent's stdout and the connection and stops reading while
// too many session/update notifications are waiting to be handled, so the
// agent blocks on the pipe instead.
type updateThrottle struct {
	r       *bufio.Reader
	line    []byte // rest of the current line not yet returned by Read
	slots   chan struct{}
	timeout time.Duration
}

func newUpdateThrottle(r io.Reader, capacity int, timeout time.Duration) *updateThrottle {
	return &updateThrottle{
		r:       bufio.NewReaderSize(r, 64*1024),
		slots:   make(chan struct{}, capacity),
		timeout: timeout,
	}
}

// Read implements io.Reader.  It returns at most one line per call and waits
// for a free slot before returning a session/update notification.
func (t *updateThrottle) Read(p []byte) (int, error) {
	if len(t.line) == 0 {
		line, err := t.r.ReadBytes('\n')
		if len(line) == 0 {
			return 0, err
		}
		if isSessionUpdate(line) {
			t.acquire()
		}
		t.line = line
	}
	n := copy(p, t.line)
	t.line = t.line[n:]
	return n, nil
}

func (t *updateThrottle) acquire() {
	select {
	case t.slots <- struct{}{}:
		return
	default:
	}
	timer := time.NewTimer(t.timeout)
	defer timer.Stop()
	select {
	case t.slots <- struct{}{}:
	case <-timer.C:
		slog.Warn("session/update handling stalled; reading on without backpressure", "waited", t.timeout)
	}
}

// release marks one session/update notification as handled.
func (t *updateThrottle) release() {
	select {
	case <-t.slots:
	default:
	}
}

// isSessionUpdate reports whether line is a session/update notification.
func isSessionUpdate(line []byte) bool {
	var msg struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	if err := json.Unmarshal(line, &msg); err != nil {
		return false
	}
	return msg.ID == nil && msg.Method == acp.ClientMethodSessionUpdate
}
