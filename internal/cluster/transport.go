package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

// ErrUnreachable is returned when a peer cannot be reached.
var ErrUnreachable = errors.New("peer unreachable")

// Transport carries internal calls between nodes. Requests and responses are
// JSON in both implementations, so tests exercise the same encoding as a real
// cluster.
type Transport interface {
	Call(ctx context.Context, to, method string, req, resp any) error
}

// Handler is what a transport delivers calls to.
type Handler interface {
	Handle(ctx context.Context, method string, body []byte) ([]byte, error)
}

// ---- HTTP transport ----

// HTTPTransport calls peers at http://<id>/internal/<method>; node ids are
// host:port addresses.
type HTTPTransport struct {
	Client *http.Client
}

// NewHTTPTransport returns a transport with pooled keep-alive connections.
func NewHTTPTransport() *HTTPTransport {
	tr := &http.Transport{
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 128,
		IdleConnTimeout:     60 * time.Second,
	}
	return &HTTPTransport{Client: &http.Client{Transport: tr}}
}

// Call implements Transport.
func (t *HTTPTransport) Call(ctx context.Context, to, method string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+to+"/internal/"+method, bytes.NewReader(body))
	if err != nil {
		return err
	}
	hr.Header.Set("Content-Type", "application/json")
	res, err := t.Client.Do(hr)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 256<<20))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	if res.StatusCode == http.StatusServiceUnavailable {
		return ErrUnreachable
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("%s %s: %s", to, method, bytes.TrimSpace(data))
	}
	if resp == nil {
		return nil
	}
	return json.Unmarshal(data, resp)
}

// ---- in-memory transport with fault injection ----

// MemNet connects in-process nodes and can crash nodes, cut links, drop
// messages and add delay. Tests and the benchmark's failure scenarios use it.
type MemNet struct {
	mu       sync.RWMutex
	handlers map[string]Handler
	down     map[string]bool
	cut      map[[2]string]bool
	dropRate float64
	delay    time.Duration
	rng      *rand.Rand
	rngMu    sync.Mutex
	calls    int64
}

// NewMemNet returns an empty network.
func NewMemNet(seed int64) *MemNet {
	return &MemNet{
		handlers: map[string]Handler{},
		down:     map[string]bool{},
		cut:      map[[2]string]bool{},
		rng:      rand.New(rand.NewSource(seed)),
	}
}

// Register attaches a node.
func (m *MemNet) Register(id string, h Handler) {
	m.mu.Lock()
	m.handlers[id] = h
	m.mu.Unlock()
}

// Crash makes a node unreachable in both directions.
func (m *MemNet) Crash(id string) { m.mu.Lock(); m.down[id] = true; m.mu.Unlock() }

// Restore brings a crashed node back.
func (m *MemNet) Restore(id string) { m.mu.Lock(); delete(m.down, id); m.mu.Unlock() }

// IsDown reports whether a node is crashed.
func (m *MemNet) IsDown(id string) bool { m.mu.RLock(); defer m.mu.RUnlock(); return m.down[id] }

// Partition cuts every link between group a and group b.
func (m *MemNet) Partition(a, b []string) {
	m.mu.Lock()
	for _, x := range a {
		for _, y := range b {
			m.cut[[2]string{x, y}] = true
			m.cut[[2]string{y, x}] = true
		}
	}
	m.mu.Unlock()
}

// Heal removes every partition.
func (m *MemNet) Heal() { m.mu.Lock(); m.cut = map[[2]string]bool{}; m.mu.Unlock() }

// SetDrop drops this fraction of calls at random.
func (m *MemNet) SetDrop(rate float64) { m.mu.Lock(); m.dropRate = rate; m.mu.Unlock() }

// SetDelay adds a fixed delay to every call.
func (m *MemNet) SetDelay(d time.Duration) { m.mu.Lock(); m.delay = d; m.mu.Unlock() }

// For returns the transport a node uses to talk to the others.
func (m *MemNet) For(from string) Transport { return &memTransport{net: m, from: from} }

type memTransport struct {
	net  *MemNet
	from string
}

func (t *memTransport) Call(ctx context.Context, to, method string, req, resp any) error {
	m := t.net
	m.mu.RLock()
	h := m.handlers[to]
	blocked := m.down[to] || m.down[t.from] || m.cut[[2]string{t.from, to}]
	drop, delay := m.dropRate, m.delay
	m.mu.RUnlock()
	if h == nil || blocked {
		return ErrUnreachable
	}
	if drop > 0 {
		m.rngMu.Lock()
		d := m.rng.Float64() < drop
		m.rngMu.Unlock()
		if d {
			return ErrUnreachable
		}
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	out, err := h.Handle(ctx, method, body)
	if err != nil {
		return err
	}
	if resp == nil {
		return nil
	}
	return json.Unmarshal(out, resp)
}
