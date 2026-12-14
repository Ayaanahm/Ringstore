// Package cluster turns local stores into a replicated key-value store.
//
// Any node can coordinate a request. It hashes the key onto the ring, sends
// the operation to the key's N replicas and answers once W of them (writes)
// or R of them (reads) have replied. With R + W > N every read overlaps the
// latest successful write on at least one replica.
//
// Replicas fall behind when they are down or cut off. Three mechanisms bring
// them back:
//   - read repair: a read that sees an older copy pushes the newest one;
//   - hinted handoff: a write that misses a replica leaves a hint on a healthy
//     node, which delivers it once the replica answers pings again;
//   - anti-entropy: nodes regularly compare Merkle trees of the keys they
//     share and copy over whatever differs, which catches anything the other
//     two missed.
//
// Membership changes build a new ring, and every node streams the keys it
// holds to their new owners, so only the arcs that changed move.
package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ayaanahm/ringstore/internal/hlc"
	"github.com/Ayaanahm/ringstore/internal/merkle"
	"github.com/Ayaanahm/ringstore/internal/ring"
	"github.com/Ayaanahm/ringstore/internal/storage"
)

// Config sets the replication and timing parameters.
type Config struct {
	ID       string
	N, R, W  int
	VNodes   int
	Timeout  time.Duration // per request
	Ping     time.Duration // heartbeat interval
	Suspect  int           // missed pings before a peer counts as down
	AEEvery  time.Duration // anti-entropy interval, 0 to disable
	AEDepth  int           // Merkle tree depth
	HintScan time.Duration // hint delivery interval
}

func (c *Config) defaults() {
	if c.N == 0 {
		c.N = 3
	}
	if c.R == 0 {
		c.R = 2
	}
	if c.W == 0 {
		c.W = 2
	}
	if c.VNodes == 0 {
		c.VNodes = 128
	}
	if c.Timeout == 0 {
		c.Timeout = 2 * time.Second
	}
	if c.Ping == 0 {
		c.Ping = 500 * time.Millisecond
	}
	if c.Suspect == 0 {
		c.Suspect = 2
	}
	if c.AEDepth == 0 {
		c.AEDepth = 10
	}
	if c.HintScan == 0 {
		c.HintScan = time.Second
	}
}

// Errors returned to clients.
var (
	ErrQuorum   = errors.New("not enough replicas answered")
	ErrNotFound = errors.New("key not found")
	ErrDown     = errors.New("node is down")
)

type ringState struct {
	version uint64
	ring    *ring.Ring
}

type peerState struct {
	missed   int
	up       bool
	lastSeen time.Time
}

// Metrics are cumulative counters.
type Metrics struct {
	Puts, Gets, Deletes      atomic.Int64
	QuorumFailures           atomic.Int64
	ReadRepairs              atomic.Int64
	HintsStored, HintsSent   atomic.Int64
	AERounds, AERepaired     atomic.Int64
	AEHashesCompared         atomic.Int64
	KeysHandedOff            atomic.Int64
	ReplicaWrites, ReplicaRd atomic.Int64
}

// Node is one member of the cluster.
type Node struct {
	cfg   Config
	store *storage.Engine
	hints *storage.Engine
	clock *hlc.Clock
	tr    Transport
	rs    atomic.Pointer[ringState]

	peerMu sync.Mutex
	peers  map[string]*peerState

	rebalanceMu sync.Mutex
	paused      atomic.Bool
	M           Metrics

	stop chan struct{}
	wg   sync.WaitGroup
	rnd  *rand.Rand
	rmu  sync.Mutex
}

// NewNode creates a node. members is the initial ring, which should include
// cfg.ID unless the node is going to join an existing cluster.
func NewNode(cfg Config, store, hints *storage.Engine, tr Transport, members []string) *Node {
	cfg.defaults()
	n := &Node{
		cfg: cfg, store: store, hints: hints, clock: hlc.New(), tr: tr,
		peers: map[string]*peerState{},
		stop:  make(chan struct{}),
		rnd:   rand.New(rand.NewSource(int64(ring.Hash(cfg.ID)))),
	}
	n.rs.Store(&ringState{version: 1, ring: ring.New(members, cfg.VNodes)})
	for _, m := range members {
		if m != cfg.ID {
			n.peers[m] = &peerState{up: true}
		}
	}
	return n
}

// ID returns the node's id.
func (n *Node) ID() string { return n.cfg.ID }

// Config returns the node's configuration.
func (n *Node) Config() Config { return n.cfg }

// Ring returns the current ring and its version.
func (n *Node) Ring() (*ring.Ring, uint64) {
	s := n.rs.Load()
	return s.ring, s.version
}

// Store exposes the local store, for tests and status pages.
func (n *Node) Store() *storage.Engine { return n.store }

// HintCount returns how many hints this node holds for other nodes.
func (n *Node) HintCount() int { return n.hints.LiveLen() }

// Start runs the background loops: heartbeats, hint delivery, anti-entropy.
func (n *Node) Start() {
	n.loop(n.cfg.Ping, n.heartbeat)
	n.loop(n.cfg.HintScan, n.deliverHints)
	if n.cfg.AEEvery > 0 {
		n.loop(n.cfg.AEEvery, func() { n.AntiEntropyRound() })
	}
}

// Stop ends the background loops.
func (n *Node) Stop() {
	select {
	case <-n.stop:
	default:
		close(n.stop)
	}
	n.wg.Wait()
}

// Pause makes the node refuse all calls and skip its loops, like a crash
// that keeps the disk. Resume undoes it. Used by the demo.
func (n *Node) Pause()        { n.paused.Store(true) }
func (n *Node) Resume()       { n.paused.Store(false) }
func (n *Node) Paused() bool  { return n.paused.Load() }
func (n *Node) jitter() int64 { n.rmu.Lock(); defer n.rmu.Unlock(); return n.rnd.Int63() }

func (n *Node) loop(every time.Duration, fn func()) {
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		// Spread nodes' timers so they do not all fire together.
		time.Sleep(time.Duration(n.jitter() % int64(every)))
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-n.stop:
				return
			case <-t.C:
				if !n.paused.Load() {
					fn()
				}
			}
		}
	}()
}

// ---------- failure detection and ring gossip ----------

// IsUp reports whether a peer answered its recent pings.
func (n *Node) IsUp(id string) bool {
	if id == n.cfg.ID {
		return !n.paused.Load()
	}
	n.peerMu.Lock()
	defer n.peerMu.Unlock()
	p, ok := n.peers[id]
	return !ok || p.up
}

func (n *Node) markPeer(id string, ok bool) {
	if id == n.cfg.ID {
		return
	}
	n.peerMu.Lock()
	defer n.peerMu.Unlock()
	p := n.peers[id]
	if p == nil {
		p = &peerState{up: true}
		n.peers[id] = p
	}
	if ok {
		p.missed, p.up, p.lastSeen = 0, true, time.Now()
		return
	}
	p.missed++
	if p.missed >= n.cfg.Suspect {
		p.up = false
	}
}

// PeerStatus is a peer as this node sees it.
type PeerStatus struct {
	ID       string    `json:"id"`
	Up       bool      `json:"up"`
	LastSeen time.Time `json:"last_seen"`
}

// Peers lists the ring's other members and whether they look up.
func (n *Node) Peers() []PeerStatus {
	r, _ := n.Ring()
	n.peerMu.Lock()
	defer n.peerMu.Unlock()
	var out []PeerStatus
	for _, id := range r.Nodes() {
		if id == n.cfg.ID {
			continue
		}
		p := n.peers[id]
		st := PeerStatus{ID: id, Up: true}
		if p != nil {
			st.Up, st.LastSeen = p.up, p.lastSeen
		}
		out = append(out, st)
	}
	return out
}

type pingReq struct {
	From        string   `json:"from"`
	RingVersion uint64   `json:"ring_version"`
	Members     []string `json:"members"`
}

type pingResp struct {
	ID          string   `json:"id"`
	RingVersion uint64   `json:"ring_version"`
	Members     []string `json:"members"`
}

// Heartbeat pings every peer once now (tests and admin).
func (n *Node) Heartbeat() { n.heartbeat() }

func (n *Node) heartbeat() {
	r, v := n.Ring()
	var wg sync.WaitGroup
	for _, id := range r.Nodes() {
		if id == n.cfg.ID {
			continue
		}
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.Ping)
			defer cancel()
			var resp pingResp
			err := n.tr.Call(ctx, id, "ping", pingReq{From: n.cfg.ID, RingVersion: v, Members: r.Nodes()}, &resp)
			n.markPeer(id, err == nil)
			if err == nil {
				n.adoptAndRebalance(resp.RingVersion, resp.Members)
			}
		}(id)
	}
	wg.Wait()
}

// adoptRing switches to a newer ring learned from a peer. It returns the
// ring it replaced, or nil if the offered ring was not newer.
func (n *Node) adoptRing(version uint64, members []string) *ring.Ring {
	for {
		cur := n.rs.Load()
		if version <= cur.version {
			return nil
		}
		next := &ringState{version: version, ring: ring.New(members, n.cfg.VNodes)}
		if n.rs.CompareAndSwap(cur, next) {
			n.peerMu.Lock()
			for _, m := range members {
				if m != n.cfg.ID && n.peers[m] == nil {
					n.peers[m] = &peerState{up: true}
				}
			}
			n.peerMu.Unlock()
			return cur.ring
		}
	}
}

// adoptAndRebalance adopts a newer ring and hands off keys in the background.
func (n *Node) adoptAndRebalance(version uint64, members []string) {
	if old := n.adoptRing(version, members); old != nil {
		go n.Rebalance(old)
	}
}

// ---------- coordinator: client operations ----------

// Result is what a client read or write returns.
type Result struct {
	Key      string   `json:"key"`
	Value    []byte   `json:"value,omitempty"`
	TS       uint64   `json:"ts"`
	Writer   string   `json:"writer"`
	Replicas []string `json:"replicas"`
	Acks     int      `json:"acks"`
	Repaired int      `json:"repaired,omitempty"`
}

// Put writes a value through a write quorum.
func (n *Node) Put(ctx context.Context, key string, value []byte) (Result, error) {
	n.M.Puts.Add(1)
	return n.write(ctx, storage.Record{Key: key, Value: value})
}

// Delete writes a tombstone through a write quorum.
func (n *Node) Delete(ctx context.Context, key string) (Result, error) {
	n.M.Deletes.Add(1)
	return n.write(ctx, storage.Record{Key: key, Tombstone: true})
}

type putReq struct {
	Rec storage.Record `json:"rec"`
}
type putResp struct {
	Applied bool `json:"applied"`
}

func (n *Node) write(ctx context.Context, rec storage.Record) (Result, error) {
	if n.paused.Load() {
		return Result{}, ErrDown
	}
	r, _ := n.Ring()
	prefs := r.Preference(rec.Key, n.cfg.N)
	rec.TS, rec.Writer = n.clock.Now(), n.cfg.ID
	res := Result{Key: rec.Key, TS: rec.TS, Writer: rec.Writer, Replicas: prefs, Value: rec.Value}

	// The replica calls outlive the client's request: once W replicas have
	// answered, the client gets its reply and the rest finish in the
	// background. Detach from the request's cancellation so a fast reply does
	// not abort the stragglers (which would leave needless hints).
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), n.cfg.Timeout)
	type out struct {
		id  string
		err error
	}
	ch := make(chan out, len(prefs))
	for _, id := range prefs {
		go func(id string) { ch <- out{id, n.replicaPut(ctx, id, rec)} }(id)
	}
	need := min(n.cfg.W, len(prefs))
	acks, done := 0, 0
	var failed []string
	for done < len(prefs) && acks < need {
		o := <-ch
		done++
		if o.err == nil {
			acks++
		} else {
			failed = append(failed, o.id)
		}
	}
	res.Acks = acks
	// Collect the stragglers in the background so the client is not held
	// up by a slow replica, then leave hints for any that failed.
	go func() {
		defer cancel()
		for done < len(prefs) {
			o := <-ch
			done++
			if o.err != nil {
				failed = append(failed, o.id)
			}
		}
		for _, id := range failed {
			n.storeHint(id, rec, prefs)
		}
	}()
	if acks < need {
		n.M.QuorumFailures.Add(1)
		return res, fmt.Errorf("%w: %d of %d acknowledged the write, %d needed", ErrQuorum, acks, len(prefs), need)
	}
	return res, nil
}

func (n *Node) replicaPut(ctx context.Context, id string, rec storage.Record) error {
	if id == n.cfg.ID {
		_, err := n.store.Apply(rec)
		n.M.ReplicaWrites.Add(1)
		return err
	}
	var resp putResp
	err := n.tr.Call(ctx, id, "put", putReq{Rec: rec}, &resp)
	n.observe(id, err)
	return err
}

func (n *Node) observe(id string, err error) {
	if err == nil {
		n.markPeer(id, true)
	} else if errors.Is(err, ErrUnreachable) {
		n.markPeer(id, false)
	}
}

type getReq struct {
	Key string `json:"key"`
}
type getResp struct {
	Rec   storage.Record `json:"rec"`
	Found bool           `json:"found"`
}

// Get reads a key through a read quorum and repairs stale replicas.
func (n *Node) Get(ctx context.Context, key string) (Result, error) {
	n.M.Gets.Add(1)
	if n.paused.Load() {
		return Result{}, ErrDown
	}
	r, _ := n.Ring()
	prefs := r.Preference(key, n.cfg.N)
	res := Result{Key: key, Replicas: prefs}
	// Late answers are still used for read repair after the client has its
	// reply, so they must not be cancelled with the request.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), n.cfg.Timeout)

	type out struct {
		id string
		gr getResp
		ok bool
	}
	ch := make(chan out, len(prefs))
	for _, id := range prefs {
		go func(id string) {
			gr, err := n.replicaGet(ctx, id, key)
			ch <- out{id, gr, err == nil}
		}(id)
	}
	need := min(n.cfg.R, len(prefs))
	var got []out
	done := 0
	for done < len(prefs) && len(got) < need {
		o := <-ch
		done++
		if o.ok {
			got = append(got, o)
		}
	}
	if len(got) < need {
		go func() {
			for ; done < len(prefs); done++ {
				<-ch
			}
			cancel()
		}()
		n.M.QuorumFailures.Add(1)
		return res, fmt.Errorf("%w: %d of %d replicas answered the read, %d needed", ErrQuorum, len(got), len(prefs), need)
	}
	var best storage.Record
	found := false
	for _, o := range got {
		if o.gr.Found && (!found || storage.Newer(o.gr.Rec, best)) {
			best, found = o.gr.Rec, true
		}
	}
	// Repair what we saw now, and the late answers in the background.
	stale := func(o out) bool { return found && (!o.gr.Found || storage.Newer(best, o.gr.Rec)) }
	for _, o := range got {
		if stale(o) {
			res.Repaired++
			go n.repair(o.id, best)
		}
	}
	go func() {
		defer cancel()
		for ; done < len(prefs); done++ {
			o := <-ch
			if o.ok && stale(o) {
				n.repair(o.id, best)
			}
		}
	}()
	if !found || best.Tombstone {
		if found {
			res.TS, res.Writer = best.TS, best.Writer
		}
		return res, ErrNotFound
	}
	n.clock.Observe(best.TS)
	res.Value, res.TS, res.Writer, res.Acks = best.Value, best.TS, best.Writer, len(got)
	return res, nil
}

func (n *Node) repair(id string, rec storage.Record) {
	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.Timeout)
	defer cancel()
	if n.replicaPut(ctx, id, rec) == nil {
		n.M.ReadRepairs.Add(1)
	}
}

func (n *Node) replicaGet(ctx context.Context, id, key string) (getResp, error) {
	if id == n.cfg.ID {
		n.M.ReplicaRd.Add(1)
		rec, ok := n.store.Get(key)
		return getResp{Rec: rec, Found: ok}, nil
	}
	var resp getResp
	err := n.tr.Call(ctx, id, "get", getReq{Key: key}, &resp)
	n.observe(id, err)
	return resp, err
}

// ---------- hinted handoff ----------

type hintReq struct {
	For string         `json:"for"`
	Rec storage.Record `json:"rec"`
}

func hintKey(target, key string) string { return target + "\x00" + key }

// storeHint leaves the write for an unreachable replica on the first healthy
// node after the preference list, or on this node if none answers.
func (n *Node) storeHint(target string, rec storage.Record, prefs []string) {
	r, _ := n.Ring()
	cands := r.Preference(rec.Key, r.Len())
	in := map[string]bool{}
	for _, p := range prefs {
		in[p] = true
	}
	for _, c := range cands {
		if in[c] || c == target || !n.IsUp(c) {
			continue
		}
		if c == n.cfg.ID {
			break
		}
		ctx, cancel := context.WithTimeout(context.Background(), n.cfg.Timeout)
		err := n.tr.Call(ctx, c, "hint", hintReq{For: target, Rec: rec}, nil)
		cancel()
		n.observe(c, err)
		if err == nil {
			n.M.HintsStored.Add(1)
			return
		}
	}
	n.keepHint(target, rec)
}

func (n *Node) keepHint(target string, rec storage.Record) {
	b, _ := json.Marshal(hintReq{For: target, Rec: rec})
	// The hint's own version is the record's, so a newer hint for the same
	// key replaces an older one.
	if ok, _ := n.hints.Apply(storage.Record{Key: hintKey(target, rec.Key), Value: b, TS: rec.TS, Writer: rec.Writer}); ok {
		n.M.HintsStored.Add(1)
	}
}

func (n *Node) deliverHints() {
	for _, h := range n.hints.Snapshot(nil) {
		if h.Tombstone {
			continue
		}
		var hr hintReq
		if json.Unmarshal(h.Value, &hr) != nil {
			n.hints.Delete(h.Key)
			continue
		}
		r, _ := n.Ring()
		if !contains(r.Nodes(), hr.For) {
			// The target left the ring; give the write to the key's owners.
			for _, p := range r.Preference(hr.Rec.Key, n.cfg.N) {
				ctx, cancel := context.WithTimeout(context.Background(), n.cfg.Timeout)
				_ = n.replicaPut(ctx, p, hr.Rec)
				cancel()
			}
			n.hints.Delete(h.Key)
			continue
		}
		if !n.IsUp(hr.For) {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), n.cfg.Timeout)
		err := n.replicaPut(ctx, hr.For, hr.Rec)
		cancel()
		if err == nil {
			n.hints.Delete(h.Key)
			n.M.HintsSent.Add(1)
		}
	}
}

// DeliverHints runs one delivery pass now (tests and admin).
func (n *Node) DeliverHints() { n.deliverHints() }

// ---------- anti-entropy ----------

type treeReq struct {
	Peer        string `json:"peer"`
	Depth       int    `json:"depth"`
	RingVersion uint64 `json:"ring_version"`
}
type treeResp struct {
	Levels [][]uint64 `json:"levels"`
}
type bucketReq struct {
	Peer    string `json:"peer"`
	Depth   int    `json:"depth"`
	Buckets []int  `json:"buckets"`
}
type recsMsg struct {
	Recs []storage.Record `json:"recs"`
}

// shared returns the local records whose replicas include both this node and peer.
func (n *Node) shared(peer string) []storage.Record {
	r, _ := n.Ring()
	return n.store.Snapshot(func(key string) bool {
		prefs := r.Preference(key, n.cfg.N)
		return contains(prefs, n.cfg.ID) && contains(prefs, peer)
	})
}

func entries(recs []storage.Record) []merkle.Entry {
	out := make([]merkle.Entry, len(recs))
	for i, r := range recs {
		out[i] = merkle.Entry{Key: r.Key, KeyHash: ring.Hash(r.Key), TS: r.TS, Writer: r.Writer, Tombstone: r.Tombstone}
	}
	return out
}

// AERound reports what one anti-entropy exchange did.
type AERound struct {
	Peer      string `json:"peer"`
	InSync    bool   `json:"in_sync"`
	Buckets   int    `json:"buckets"`
	Compared  int    `json:"compared"`
	Pulled    int    `json:"pulled"`
	Pushed    int    `json:"pushed"`
	SharedKey int    `json:"shared_keys"`
}

// AntiEntropyRound syncs with one random live peer that shares keys.
func (n *Node) AntiEntropyRound() AERound {
	r, _ := n.Ring()
	var cands []string
	for _, id := range r.Nodes() {
		if id != n.cfg.ID && n.IsUp(id) {
			cands = append(cands, id)
		}
	}
	if len(cands) == 0 {
		return AERound{}
	}
	peer := cands[n.jitter()%int64(len(cands))]
	return n.SyncWith(peer)
}

// SyncWith compares Merkle trees with peer and exchanges differing keys.
func (n *Node) SyncWith(peer string) AERound {
	n.M.AERounds.Add(1)
	out := AERound{Peer: peer}
	_, version := n.Ring()
	local := n.shared(peer)
	out.SharedKey = len(local)
	depth := n.cfg.AEDepth
	mine := merkle.Build(entries(local), depth)
	ctx, cancel := context.WithTimeout(context.Background(), 4*n.cfg.Timeout)
	defer cancel()
	var tr treeResp
	if err := n.tr.Call(ctx, peer, "ae.tree", treeReq{Peer: n.cfg.ID, Depth: depth, RingVersion: version}, &tr); err != nil {
		n.observe(peer, err)
		return out
	}
	theirs := &merkle.Tree{Depth: depth, Levels: tr.Levels}
	if len(tr.Levels) != depth+1 {
		return out
	}
	diff, compared := mine.Diff(theirs)
	out.Compared = compared
	n.M.AEHashesCompared.Add(int64(compared))
	if len(diff) == 0 {
		out.InSync = true
		return out
	}
	out.Buckets = len(diff)
	var remote recsMsg
	if err := n.tr.Call(ctx, peer, "ae.bucket", bucketReq{Peer: n.cfg.ID, Depth: depth, Buckets: diff}, &remote); err != nil {
		n.observe(peer, err)
		return out
	}
	inDiff := map[int]bool{}
	for _, b := range diff {
		inDiff[b] = true
	}
	mineByKey := map[string]storage.Record{}
	for _, rec := range local {
		if inDiff[merkle.Bucket(ring.Hash(rec.Key), depth)] {
			mineByKey[rec.Key] = rec
		}
	}
	var push []storage.Record
	for _, rec := range remote.Recs {
		cur, ok := mineByKey[rec.Key]
		if !ok || storage.Newer(rec, cur) {
			if applied, _ := n.store.Apply(rec); applied {
				out.Pulled++
			}
		} else if storage.Newer(cur, rec) {
			push = append(push, cur)
		}
		delete(mineByKey, rec.Key)
	}
	for _, rec := range mineByKey {
		push = append(push, rec)
	}
	if len(push) > 0 {
		if err := n.tr.Call(ctx, peer, "ae.push", recsMsg{Recs: push}, nil); err == nil {
			out.Pushed = len(push)
		}
	}
	n.M.AERepaired.Add(int64(out.Pulled + out.Pushed))
	return out
}

// ---------- membership changes ----------

type ringReq struct {
	Version uint64   `json:"version"`
	Members []string `json:"members"`
}

type joinReq struct {
	ID string `json:"id"`
}

// Join asks seed to add this node to its cluster.
func (n *Node) Join(ctx context.Context, seed string) error {
	var resp ringReq
	if err := n.tr.Call(ctx, seed, "join", joinReq{ID: n.cfg.ID}, &resp); err != nil {
		return err
	}
	n.adoptAndRebalance(resp.Version, resp.Members)
	return nil
}

// AddMember adds id to the ring and tells every member.
func (n *Node) AddMember(ctx context.Context, id string) ringReq {
	r, v := n.Ring()
	if contains(r.Nodes(), id) {
		return ringReq{Version: v, Members: r.Nodes()}
	}
	next := ringReq{Version: v + 1, Members: append(r.Nodes(), id)}
	sort.Strings(next.Members)
	n.adoptAndRebalance(next.Version, next.Members)
	n.broadcastRing(ctx, next)
	return next
}

// Leave removes this node from the ring, hands its keys to their new owners
// and tells the others.
func (n *Node) Leave(ctx context.Context) error {
	r, v := n.Ring()
	next := ringReq{Version: v + 1, Members: r.Without(n.cfg.ID).Nodes()}
	n.broadcastRing(ctx, next)
	if old := n.adoptRing(next.Version, next.Members); old != nil {
		n.Rebalance(old)
	}
	return nil
}

func (n *Node) broadcastRing(ctx context.Context, rq ringReq) {
	var wg sync.WaitGroup
	targets := map[string]bool{}
	r, _ := n.Ring()
	for _, m := range append(r.Nodes(), rq.Members...) {
		targets[m] = true
	}
	for m := range targets {
		if m == n.cfg.ID {
			continue
		}
		wg.Add(1)
		go func(m string) {
			defer wg.Done()
			_ = n.tr.Call(ctx, m, "ring", rq, nil)
		}(m)
	}
	wg.Wait()
}

// Rebalance hands keys to their new replicas after the ring changed from old
// to the current ring. Each local key goes only to nodes that are replicas now
// but were not before (pass nil to send to every replica). Keys this node no
// longer replicates are dropped once every new replica has them. It is safe
// to run again; anti-entropy covers anything a failed handoff missed.
func (n *Node) Rebalance(old *ring.Ring) (moved int) {
	n.rebalanceMu.Lock()
	defer n.rebalanceMu.Unlock()
	r, _ := n.Ring()
	batches := map[string][]storage.Record{}
	type drop struct {
		rec     storage.Record
		targets []string
	}
	var drops []drop
	for _, rec := range n.store.Snapshot(nil) {
		h := ring.Hash(rec.Key)
		prefs := r.PreferenceForHash(h, n.cfg.N)
		var before []string
		if old != nil {
			before = old.PreferenceForHash(h, n.cfg.N)
		}
		var targets []string
		for _, p := range prefs {
			if p != n.cfg.ID && !contains(before, p) {
				batches[p] = append(batches[p], rec)
				targets = append(targets, p)
			}
		}
		if !contains(prefs, n.cfg.ID) {
			drops = append(drops, drop{rec, targets})
		}
	}
	delivered := map[string]bool{}
	for peer, recs := range batches {
		ok := true
		for i := 0; i < len(recs); i += 500 {
			chunk := recs[i:min(i+500, len(recs))]
			ctx, cancel := context.WithTimeout(context.Background(), 4*n.cfg.Timeout)
			var resp pushResp
			err := n.tr.Call(ctx, peer, "ae.push", recsMsg{Recs: chunk}, &resp)
			cancel()
			if err != nil {
				ok = false
				break
			}
			moved += resp.Applied
		}
		delivered[peer] = ok
	}
	dropped := 0
	for _, d := range drops {
		all := true
		for _, p := range d.targets {
			if !delivered[p] {
				all = false
				break
			}
		}
		if all && n.store.DeleteIf(d.rec) {
			dropped++
		}
	}
	if dropped > 0 {
		// Rewrite the log so handed-off keys do not come back after a restart.
		_, _ = n.store.Compact(uint64(time.Now().UnixMilli()))
	}
	n.M.KeysHandedOff.Add(int64(moved))
	return moved
}

type pushResp struct {
	Applied int `json:"applied"`
}

// ---------- serving internal calls ----------

// Handle serves calls from other nodes.
func (n *Node) Handle(_ context.Context, method string, body []byte) ([]byte, error) {
	if n.paused.Load() {
		return nil, ErrUnreachable
	}
	switch method {
	case "put":
		var rq putReq
		if err := json.Unmarshal(body, &rq); err != nil {
			return nil, err
		}
		n.clock.Observe(rq.Rec.TS)
		ok, err := n.store.Apply(rq.Rec)
		if err != nil {
			return nil, err
		}
		n.M.ReplicaWrites.Add(1)
		return json.Marshal(putResp{Applied: ok})
	case "get":
		var rq getReq
		if err := json.Unmarshal(body, &rq); err != nil {
			return nil, err
		}
		n.M.ReplicaRd.Add(1)
		rec, ok := n.store.Get(rq.Key)
		return json.Marshal(getResp{Rec: rec, Found: ok})
	case "hint":
		var rq hintReq
		if err := json.Unmarshal(body, &rq); err != nil {
			return nil, err
		}
		n.keepHint(rq.For, rq.Rec)
		return []byte("{}"), nil
	case "ping":
		var rq pingReq
		if err := json.Unmarshal(body, &rq); err != nil {
			return nil, err
		}
		n.markPeer(rq.From, true)
		n.adoptAndRebalance(rq.RingVersion, rq.Members)
		r, v := n.Ring()
		return json.Marshal(pingResp{ID: n.cfg.ID, RingVersion: v, Members: r.Nodes()})
	case "ae.tree":
		var rq treeReq
		if err := json.Unmarshal(body, &rq); err != nil {
			return nil, err
		}
		t := merkle.Build(entries(n.shared(rq.Peer)), rq.Depth)
		return json.Marshal(treeResp{Levels: t.Levels})
	case "ae.bucket":
		var rq bucketReq
		if err := json.Unmarshal(body, &rq); err != nil {
			return nil, err
		}
		want := map[int]bool{}
		for _, b := range rq.Buckets {
			want[b] = true
		}
		var recs []storage.Record
		for _, rec := range n.shared(rq.Peer) {
			if want[merkle.Bucket(ring.Hash(rec.Key), rq.Depth)] {
				recs = append(recs, rec)
			}
		}
		return json.Marshal(recsMsg{Recs: recs})
	case "ae.push":
		var rq recsMsg
		if err := json.Unmarshal(body, &rq); err != nil {
			return nil, err
		}
		applied := 0
		for _, rec := range rq.Recs {
			n.clock.Observe(rec.TS)
			if ok, err := n.store.Apply(rec); err != nil {
				return nil, err
			} else if ok {
				applied++
			}
		}
		return json.Marshal(pushResp{Applied: applied})
	case "ring":
		var rq ringReq
		if err := json.Unmarshal(body, &rq); err != nil {
			return nil, err
		}
		n.adoptAndRebalance(rq.Version, rq.Members)
		return []byte("{}"), nil
	case "status":
		return json.Marshal(n.Status())
	case "join":
		var rq joinReq
		if err := json.Unmarshal(body, &rq); err != nil {
			return nil, err
		}
		return json.Marshal(n.AddMember(context.Background(), rq.ID))
	}
	return nil, fmt.Errorf("unknown method %q", method)
}

func contains(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false
}
