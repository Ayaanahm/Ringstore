package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Ayaanahm/ringstore/internal/ring"
)

// NodeStatus is what /status reports.
type NodeStatus struct {
	ID          string           `json:"id"`
	Up          bool             `json:"up"`
	RingVersion uint64           `json:"ring_version"`
	Members     []string         `json:"members"`
	Peers       []PeerStatus     `json:"peers"`
	Keys        int              `json:"keys"`
	Tombstones  int              `json:"tombstones"`
	Hints       int              `json:"hints"`
	LogBytes    int64            `json:"log_bytes"`
	N           int              `json:"n"`
	R           int              `json:"r"`
	W           int              `json:"w"`
	VNodes      int              `json:"vnodes"`
	Ownership   float64          `json:"ownership"`
	Counters    map[string]int64 `json:"counters"`
}

// Status returns this node's view of itself.
func (n *Node) Status() NodeStatus {
	r, v := n.Ring()
	live := n.store.LiveLen()
	return NodeStatus{
		ID: n.cfg.ID, Up: !n.paused.Load(), RingVersion: v, Members: r.Nodes(), Peers: n.Peers(),
		Keys: live, Tombstones: n.store.Len() - live, Hints: n.HintCount(), LogBytes: n.store.LogSize(),
		N: n.cfg.N, R: n.cfg.R, W: n.cfg.W, VNodes: n.cfg.VNodes, Ownership: r.Ownership()[n.cfg.ID],
		Counters: map[string]int64{
			"puts": n.M.Puts.Load(), "gets": n.M.Gets.Load(), "deletes": n.M.Deletes.Load(),
			"quorum_failures": n.M.QuorumFailures.Load(), "read_repairs": n.M.ReadRepairs.Load(),
			"hints_stored": n.M.HintsStored.Load(), "hints_delivered": n.M.HintsSent.Load(),
			"ae_rounds": n.M.AERounds.Load(), "ae_repaired": n.M.AERepaired.Load(),
			"keys_handed_off": n.M.KeysHandedOff.Load(),
		},
	}
}

// Server is a node's HTTP front: the client API, admin calls, internal RPC
// and the dashboard.
type Server struct {
	Node    *Node
	Static  http.Handler // dashboard files, optional
	Extra   func(mux *http.ServeMux)
	MaxBody int64
}

const keyPrefix = "/kv/"

// Handler returns the HTTP handler.
func (s *Server) Handler() http.Handler {
	if s.MaxBody == 0 {
		s.MaxBody = 1 << 20
	}
	mux := http.NewServeMux()
	mux.HandleFunc(keyPrefix, s.kv)
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, s.Node.Status()) })
	mux.HandleFunc("GET /cluster", s.cluster)
	mux.HandleFunc("GET /ring", s.ring)
	mux.HandleFunc("GET /locate/{key...}", s.locate)
	mux.HandleFunc("POST /admin/join", s.join)
	mux.HandleFunc("POST /admin/leave", func(w http.ResponseWriter, r *http.Request) {
		if err := s.Node.Leave(r.Context()); err != nil {
			writeErr(w, 500, err)
			return
		}
		writeJSON(w, 200, map[string]any{"left": s.Node.ID()})
	})
	mux.HandleFunc("POST /admin/sync", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, s.Node.AntiEntropyRound()) })
	mux.HandleFunc("POST /internal/{method}", s.internal)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if s.Node.Paused() {
			writeErr(w, 503, ErrDown)
			return
		}
		writeJSON(w, 200, map[string]string{"status": "ok"})
	})
	if s.Extra != nil {
		s.Extra(mux)
	}
	if s.Static != nil {
		mux.Handle("/", s.Static)
	}
	return mux
}

// ValueOut is a value as the client API returns it.
type ValueOut struct {
	Key      string   `json:"key"`
	Value    string   `json:"value,omitempty"`
	Encoding string   `json:"encoding,omitempty"`
	Version  Version  `json:"version"`
	Replicas []string `json:"replicas"`
	Acks     int      `json:"acks,omitempty"`
	Repaired int      `json:"read_repairs,omitempty"`
	Deleted  bool     `json:"deleted,omitempty"`
}

// Version identifies one write.
type Version struct {
	TS     uint64 `json:"ts"`
	Writer string `json:"writer"`
}

func valueOut(res Result) ValueOut {
	v := ValueOut{Key: res.Key, Version: Version{res.TS, res.Writer}, Replicas: res.Replicas, Acks: res.Acks, Repaired: res.Repaired}
	if utf8.Valid(res.Value) {
		v.Value = string(res.Value)
	} else {
		b, _ := json.Marshal(res.Value) // base64
		v.Value, v.Encoding = strings.Trim(string(b), `"`), "base64"
	}
	return v
}

func (s *Server) kv(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, keyPrefix)
	if key == "" || len(key) > 1024 {
		writeErr(w, 400, errors.New("key must be 1 to 1024 bytes"))
		return
	}
	switch r.Method {
	case http.MethodGet:
		res, err := s.Node.Get(r.Context(), key)
		if errors.Is(err, ErrNotFound) {
			writeJSON(w, 404, map[string]any{"error": "not found", "key": key, "replicas": res.Replicas})
			return
		}
		if err != nil {
			writeErr(w, statusFor(err), err)
			return
		}
		if r.URL.Query().Get("raw") == "1" {
			w.Header().Set("X-Version", res.Writer)
			_, _ = w.Write(res.Value)
			return
		}
		writeJSON(w, 200, valueOut(res))
	case http.MethodPut, http.MethodPost:
		body, err := io.ReadAll(io.LimitReader(r.Body, s.MaxBody+1))
		if err != nil {
			writeErr(w, 400, err)
			return
		}
		if int64(len(body)) > s.MaxBody {
			writeErr(w, 413, errors.New("value too large"))
			return
		}
		res, err := s.Node.Put(r.Context(), key, body)
		if err != nil {
			writeErr(w, statusFor(err), err)
			return
		}
		writeJSON(w, 200, valueOut(res))
	case http.MethodDelete:
		res, err := s.Node.Delete(r.Context(), key)
		if err != nil {
			writeErr(w, statusFor(err), err)
			return
		}
		out := valueOut(res)
		out.Deleted = true
		writeJSON(w, 200, out)
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		writeErr(w, 405, errors.New("method not allowed"))
	}
}

func statusFor(err error) int {
	switch {
	case errors.Is(err, ErrQuorum):
		return 503
	case errors.Is(err, ErrDown):
		return 503
	}
	return 500
}

func (s *Server) cluster(w http.ResponseWriter, r *http.Request) {
	rg, _ := s.Node.Ring()
	members := rg.Nodes()
	out := make([]NodeStatus, len(members))
	var wg sync.WaitGroup
	for i, m := range members {
		wg.Add(1)
		go func(i int, m string) {
			defer wg.Done()
			if m == s.Node.ID() {
				out[i] = s.Node.Status()
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
			defer cancel()
			var st NodeStatus
			if err := s.Node.tr.Call(ctx, m, "status", struct{}{}, &st); err != nil {
				st = NodeStatus{ID: m, Up: false}
			}
			out[i] = st
		}(i, m)
	}
	wg.Wait()
	writeJSON(w, 200, map[string]any{"nodes": out, "self": s.Node.ID()})
}

func (s *Server) ring(w http.ResponseWriter, r *http.Request) {
	rg, v := s.Node.Ring()
	writeJSON(w, 200, map[string]any{"version": v, "vnodes": rg.VNodes(), "arcs": rg.Arcs(), "ownership": rg.Ownership()})
}

func (s *Server) locate(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	rg, _ := s.Node.Ring()
	h := ring.Hash(key)
	writeJSON(w, 200, map[string]any{"key": key, "hash": h, "replicas": rg.PreferenceForHash(h, s.Node.cfg.N)})
}

func (s *Server) join(w http.ResponseWriter, r *http.Request) {
	var rq struct {
		Seed string `json:"seed"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&rq); err != nil || rq.Seed == "" {
		writeErr(w, 400, errors.New(`send {"seed": "host:port"}`))
		return
	}
	if err := s.Node.Join(r.Context(), rq.Seed); err != nil {
		writeErr(w, 502, err)
		return
	}
	rg, v := s.Node.Ring()
	writeJSON(w, 200, map[string]any{"ring_version": v, "members": rg.Nodes()})
}

func (s *Server) internal(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 256<<20))
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	out, err := s.Node.Handle(r.Context(), r.PathValue("method"), body)
	if errors.Is(err, ErrUnreachable) {
		writeErr(w, 503, ErrDown)
		return
	}
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(out)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	_ = enc.Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

// SortedIDs is a helper for stable output.
func SortedIDs(m map[string]*Node) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
