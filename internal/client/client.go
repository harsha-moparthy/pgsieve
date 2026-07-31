// Package client is a minimal SSE sync client used by the test suite and the
// benchmark harness. It maintains local state by applying upserts/removes
// keyed by (table, pk) and records the full event sequence for invariant
// checking.
package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/harsha-moparthy/pgsieve/internal/engine"
)

// TimedEvent is an event with its receive timestamp.
type TimedEvent struct {
	engine.Event
	ReceivedAt time.Time
}

// Client is one connected subscriber.
type Client struct {
	User string

	mu     sync.Mutex
	state  map[string]map[string]map[string]string // table -> pk -> row
	events []TimedEvent
	ready  chan struct{}
	done   chan struct{}
	err    error

	// onEvent, if set, is called synchronously for each event (before it is
	// applied to state). Used by the benchmark for latency capture.
	onEvent func(TimedEvent)

	cancel context.CancelFunc
}

// Connect subscribes user via SSE and starts applying events. It returns
// once the connection is established (the "ready" event may not have arrived
// yet; use WaitReady). onEvent, if non-nil, is invoked synchronously for
// every event before it is applied.
func Connect(ctx context.Context, baseURL, user string, httpc *http.Client, onEvent func(TimedEvent)) (*Client, error) {
	ctx, cancel := context.WithCancel(ctx)
	req, err := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("%s/sync?user=%s", baseURL, user), nil)
	if err != nil {
		cancel()
		return nil, err
	}
	if httpc == nil {
		httpc = http.DefaultClient
	}
	resp, err := httpc.Do(req)
	if err != nil {
		cancel()
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		cancel()
		return nil, fmt.Errorf("subscribe %s: HTTP %d", user, resp.StatusCode)
	}
	c := &Client{
		User:    user,
		state:   map[string]map[string]map[string]string{},
		ready:   make(chan struct{}),
		done:    make(chan struct{}),
		cancel:  cancel,
		onEvent: onEvent,
	}
	go c.read(resp)
	return c, nil
}

func (c *Client) read(resp *http.Response) {
	defer close(c.done)
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	readyClosed := false
	for sc.Scan() {
		line := sc.Bytes()
		if !bytes.HasPrefix(line, []byte("data: ")) {
			continue
		}
		var batch []engine.Event
		if err := json.Unmarshal(line[6:], &batch); err != nil {
			c.setErr(fmt.Errorf("bad event payload: %w", err))
			return
		}
		now := time.Now()
		for _, ev := range batch {
			te := TimedEvent{Event: ev, ReceivedAt: now}
			if c.onEvent != nil {
				c.onEvent(te)
			}
			c.apply(te)
			if ev.Op == "ready" && !readyClosed {
				close(c.ready)
				readyClosed = true
			}
		}
	}
	if err := sc.Err(); err != nil {
		c.setErr(err)
	}
}

func (c *Client) apply(te TimedEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, te)
	switch te.Op {
	case "upsert":
		t := c.state[te.Table]
		if t == nil {
			t = map[string]map[string]string{}
			c.state[te.Table] = t
		}
		t[te.Key] = te.Row
	case "remove":
		delete(c.state[te.Table], te.Key)
	}
}

func (c *Client) setErr(err error) {
	c.mu.Lock()
	if c.err == nil {
		c.err = err
	}
	c.mu.Unlock()
}

// Err returns the first transport/decode error, if any.
func (c *Client) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// WaitReady blocks until the initial snapshot is complete.
func (c *Client) WaitReady(ctx context.Context) error {
	select {
	case <-c.ready:
		return nil
	case <-c.done:
		if err := c.Err(); err != nil {
			return err
		}
		return fmt.Errorf("stream closed before ready")
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close terminates the subscription and waits for the reader to exit.
func (c *Client) Close() {
	c.cancel()
	<-c.done
}

// Rows returns a copy of the current rows of a table, keyed by pk.
func (c *Client) Rows(table string) map[string]map[string]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]map[string]string, len(c.state[table]))
	for k, v := range c.state[table] {
		out[k] = v
	}
	return out
}

// Events returns a copy of the event log.
func (c *Client) Events() []TimedEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]TimedEvent, len(c.events))
	copy(out, c.events)
	return out
}

// EventCount returns the number of events received so far.
func (c *Client) EventCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.events)
}
