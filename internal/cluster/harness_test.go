package cluster

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Ayaanahm/ringstore/internal/storage"
)

type testCluster struct {
	t     *testing.T
	net   *MemNet
	nodes map[string]*Node
	ids   []string
	cfg   Config
}

func newCluster(t *testing.T, n int, cfg Config) *testCluster {
	t.Helper()
	tc := &testCluster{t: t, net: NewMemNet(1), nodes: map[string]*Node{}, cfg: cfg}
	for i := 1; i <= n; i++ {
		tc.ids = append(tc.ids, fmt.Sprintf("n%d", i))
	}
	for _, id := range tc.ids {
		tc.add(id, tc.ids)
	}
	return tc
}

func (tc *testCluster) add(id string, members []string) *Node {
	store, _ := storage.Open(storage.Options{})
	hints, _ := storage.Open(storage.Options{})
	cfg := tc.cfg
	cfg.ID = id
	if cfg.Timeout == 0 {
		cfg.Timeout = 300 * time.Millisecond
	}
	node := NewNode(cfg, store, hints, tc.net.For(id), members)
	tc.net.Register(id, node)
	tc.nodes[id] = node
	return node
}

func (tc *testCluster) node(id string) *Node { return tc.nodes[id] }

// live returns a node that is not crashed, to coordinate a request.
func (tc *testCluster) live() *Node {
	for _, id := range tc.ids {
		if !tc.net.IsDown(id) {
			return tc.nodes[id]
		}
	}
	tc.t.Fatal("no live node")
	return nil
}

func (tc *testCluster) liveNot(skip ...string) *Node {
	for _, id := range tc.ids {
		if tc.net.IsDown(id) || contains(skip, id) {
			continue
		}
		return tc.nodes[id]
	}
	tc.t.Fatal("no live node")
	return nil
}

// heartbeat runs enough ping rounds for every node to update its view.
func (tc *testCluster) heartbeat() {
	for i := 0; i < tc.cfg.Suspect+1 || i < 3; i++ {
		for _, id := range tc.ids {
			if !tc.net.IsDown(id) {
				tc.nodes[id].Heartbeat()
			}
		}
	}
}

// settle waits for background goroutines (late replies, repairs, hints).
func settle() { time.Sleep(50 * time.Millisecond) }

func (tc *testCluster) put(key, val string) Result {
	tc.t.Helper()
	res, err := tc.live().Put(context.Background(), key, []byte(val))
	if err != nil {
		tc.t.Fatalf("put %s: %v", key, err)
	}
	return res
}

func (tc *testCluster) mustGet(key, want string) {
	tc.t.Helper()
	res, err := tc.live().Get(context.Background(), key)
	if err != nil {
		tc.t.Fatalf("get %s: %v", key, err)
	}
	if string(res.Value) != want {
		tc.t.Fatalf("get %s = %q, want %q", key, res.Value, want)
	}
}

// holders lists nodes whose local store has key (tombstones count).
func (tc *testCluster) holders(key string) []string {
	var out []string
	for _, id := range tc.ids {
		if _, ok := tc.nodes[id].store.Get(key); ok {
			out = append(out, id)
		}
	}
	return out
}

// antiEntropyUntilQuiet runs sync rounds between every pair until nothing moves.
func (tc *testCluster) antiEntropyUntilQuiet() (rounds int) {
	for rounds = 1; rounds <= 10; rounds++ {
		moved := 0
		for _, a := range tc.ids {
			for _, b := range tc.ids {
				if a == b || tc.net.IsDown(a) || tc.net.IsDown(b) {
					continue
				}
				r := tc.nodes[a].SyncWith(b)
				moved += r.Pulled + r.Pushed
			}
		}
		if moved == 0 {
			return rounds
		}
	}
	return rounds
}
