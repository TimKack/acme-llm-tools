// Copyright © 2026 Fazlul Shahriar. All rights reserved.
// Use of this source code is governed by the MIT License
// that can be found in the LICENSE file.

package acmeclient

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"
)

// countingClient handles session/update slowly and counts the calls.
// Other acp.Client methods are not expected to be called.
type countingClient struct {
	acp.Client
	throttle *updateThrottle
	delay    time.Duration
	updates  atomic.Int64
}

func (c *countingClient) SessionUpdate(ctx context.Context, n acp.SessionNotification) error {
	if c.throttle != nil {
		defer c.throttle.release()
	}
	time.Sleep(c.delay)
	c.updates.Add(1)
	return nil
}

// fakeAgent answers the first request it reads after sending burst
// session/update notifications, like an agent replaying a transcript on
// session/load.
func fakeAgent(t *testing.T, fromClient io.Reader, toClient io.WriteCloser, burst int) {
	t.Helper()
	go func() {
		defer toClient.Close()
		sc := bufio.NewScanner(fromClient)
		if !sc.Scan() {
			return
		}
		var req struct {
			ID json.RawMessage `json:"id"`
		}
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			t.Errorf("fake agent: bad request: %v", err)
			return
		}
		w := bufio.NewWriter(toClient)
		for i := 0; i < burst; i++ {
			fmt.Fprintf(w, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"chunk %d"}}}}`+"\n", i)
		}
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1}}`+"\n", req.ID)
		if err := w.Flush(); err != nil {
			return
		}
		// Keep the connection open until the client goes away.
		for sc.Scan() {
		}
	}()
}

func runBurst(t *testing.T, throttled bool, burst int) (*countingClient, error) {
	t.Helper()
	clientR, agentW := io.Pipe()
	agentR, clientW := io.Pipe()
	t.Cleanup(func() { clientW.Close(); clientR.Close() })

	cl := &countingClient{delay: 50 * time.Microsecond}
	var r io.Reader = clientR
	if throttled {
		cl.throttle = newUpdateThrottle(clientR, maxUnhandledUpdates, updateStallTimeout)
		r = cl.throttle
	}
	fakeAgent(t, agentR, agentW, burst)
	conn := acp.NewClientSideConnection(cl, clientW, r)
	conn.SetLogger(slogDiscard())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := conn.Initialize(ctx, acp.InitializeRequest{ProtocolVersion: acp.ProtocolVersionNumber})
	return cl, err
}

func TestUpdateThrottleSurvivesNotificationBurst(t *testing.T) {
	const burst = 5000
	cl, err := runBurst(t, true, burst)
	if err != nil {
		t.Fatalf("request after a burst of %d updates: %v", burst, err)
	}
	if got := cl.updates.Load(); got != burst {
		t.Fatalf("SessionUpdate called %d times, want %d", got, burst)
	}
}

// TestUnthrottledBurstOverflows documents the failure updateThrottle exists to
// prevent; if it starts passing, the SDK no longer drops the connection.
func TestUnthrottledBurstOverflows(t *testing.T) {
	_, err := runBurst(t, false, 5000)
	if err == nil {
		t.Skip("SDK no longer overflows on a notification burst")
	}
}

func TestUpdateThrottleBlocksUntilRelease(t *testing.T) {
	var in strings.Builder
	for i := 0; i < 3; i++ {
		in.WriteString(`{"jsonrpc":"2.0","method":"session/update","params":{}}` + "\n")
	}
	th := newUpdateThrottle(strings.NewReader(in.String()), 2, time.Hour)

	lines := make(chan string)
	go func() {
		sc := bufio.NewScanner(th)
		for sc.Scan() {
			lines <- sc.Text()
		}
		close(lines)
	}()
	for i := 0; i < 2; i++ {
		select {
		case <-lines:
		case <-time.After(5 * time.Second):
			t.Fatalf("line %d not delivered", i)
		}
	}
	select {
	case <-lines:
		t.Fatal("third update delivered before a slot was released")
	case <-time.After(50 * time.Millisecond):
	}
	th.release()
	select {
	case <-lines:
	case <-time.After(5 * time.Second):
		t.Fatal("third update not delivered after release")
	}
}

func TestUpdateThrottleDoesNotCountOtherMessages(t *testing.T) {
	in := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"result":{}}`,
		`{"jsonrpc":"2.0","id":2,"method":"session/request_permission","params":{}}`,
		`{"jsonrpc":"2.0","method":"_ext/notice","params":{}}`,
		`not json`,
		`{"jsonrpc":"2.0","method":"session/update","params":{}}`,
	}, "\n") + "\n"
	th := newUpdateThrottle(strings.NewReader(in), 1, time.Hour)

	done := make(chan []byte)
	go func() {
		b, _ := io.ReadAll(th)
		done <- b
	}()
	select {
	case b := <-done:
		if string(b) != in {
			t.Fatalf("read %q, want %q", b, in)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reader blocked on messages that are not session/update")
	}
}

func TestUpdateThrottleStallTimeout(t *testing.T) {
	in := strings.Repeat(`{"jsonrpc":"2.0","method":"session/update","params":{}}`+"\n", 3)
	th := newUpdateThrottle(strings.NewReader(in), 1, 20*time.Millisecond)
	b, err := io.ReadAll(th)
	if err != nil || string(b) != in {
		t.Fatalf("ReadAll = %d bytes, %v; want all input despite no releases", len(b), err)
	}
}

func slogDiscard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }
