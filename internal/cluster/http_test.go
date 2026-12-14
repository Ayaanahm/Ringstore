package cluster

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Ayaanahm/ringstore/internal/storage"
)

// TestHTTPClusterEndToEnd starts three real nodes on loopback ports and
// talks to them only over HTTP, the way ringctl and the dashboard do.
func TestHTTPClusterEndToEnd(t *testing.T) {
	var lns []net.Listener
	var ids []string
	for i := 0; i < 3; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns = append(lns, ln)
		ids = append(ids, ln.Addr().String())
	}
	var nodes []*Node
	for i, ln := range lns {
		store, _ := storage.Open(storage.Options{Dir: t.TempDir()})
		hints, _ := storage.Open(storage.Options{Dir: t.TempDir()})
		n := NewNode(Config{ID: ids[i], N: 3, R: 2, W: 2, Timeout: time.Second}, store, hints, NewHTTPTransport(), ids)
		nodes = append(nodes, n)
		srv := &http.Server{Handler: (&Server{Node: n}).Handler()}
		go srv.Serve(ln)
		t.Cleanup(func() { srv.Close(); n.Stop(); store.Close(); hints.Close() })
	}
	base := "http://" + ids[0]
	do := func(method, path, body string) (int, map[string]any) {
		req, _ := http.NewRequest(method, base+path, strings.NewReader(body))
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, _ := io.ReadAll(res.Body)
		var out map[string]any
		json.Unmarshal(data, &out)
		return res.StatusCode, out
	}

	if code, out := do("PUT", "/kv/user:42", "hello"); code != 200 || out["acks"].(float64) < 2 {
		t.Fatalf("put: %d %v", code, out)
	}
	if code, out := do("GET", "/kv/user:42", ""); code != 200 || out["value"] != "hello" {
		t.Fatalf("get: %d %v", code, out)
	}
	// With every node up, the third replica's late reply must not be
	// cancelled with the client's request and turned into a hint.
	time.Sleep(200 * time.Millisecond)
	for _, n := range nodes {
		if n.HintCount() != 0 {
			t.Fatalf("%s holds %d hints although every node is up", n.ID(), n.HintCount())
		}
	}
	// Every node can answer for every key.
	for _, id := range ids {
		res, err := http.Get("http://" + id + "/kv/user:42?raw=1")
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if string(b) != "hello" {
			t.Fatalf("%s returned %q", id, b)
		}
	}
	// One node paused: still writable and readable with N=3, R=W=2.
	nodes[2].Pause()
	if code, _ := do("PUT", "/kv/user:43", "still works"); code != 200 {
		t.Fatalf("put with one node down: %d", code)
	}
	if code, out := do("GET", "/kv/user:43", ""); code != 200 || out["value"] != "still works" {
		t.Fatalf("get with one node down: %d %v", code, out)
	}
	// Two paused: no quorum, so the API says 503 instead of guessing.
	nodes[1].Pause()
	if code, _ := do("PUT", "/kv/user:44", "x"); code != 503 {
		t.Fatalf("put without quorum should be 503, got %d", code)
	}
	nodes[1].Resume()
	nodes[2].Resume()
	if code, _ := do("DELETE", "/kv/user:42", ""); code != 200 {
		t.Fatalf("delete: %d", code)
	}
	if code, _ := do("GET", "/kv/user:42", ""); code != 404 {
		t.Fatalf("deleted key should be 404, got %d", code)
	}
	if code, out := do("GET", "/locate/user:43", ""); code != 200 || len(out["replicas"].([]any)) != 3 {
		t.Fatalf("locate: %d %v", code, out)
	}
}
