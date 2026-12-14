// Package ring implements a consistent hash ring with virtual nodes.
//
// Every physical node owns VNodes points on a 64-bit circle. A key is hashed
// onto the circle and belongs to the first point clockwise from it. The key's
// preference list is the first N distinct physical nodes met when walking
// clockwise, which is where its replicas live.
//
// Adding or removing one node only moves the keys whose owning arc changed,
// about 1/(nodes) of the data, instead of reshuffling everything as hash(key)
// mod n would.
package ring

import (
	"fmt"
	"sort"
	"strconv"
)

// Hash maps a string onto the ring. It is FNV-1a 64 followed by the
// splitmix64 finalizer, which spreads FNV's weak low bits across the word.
// It is stable across processes and machines, which the ring needs.
func Hash(s string) uint64 {
	const (
		offset = 14695981039346656037
		prime  = 1099511628211
	)
	h := uint64(offset)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

type point struct {
	hash uint64
	node string
}

// Ring is an immutable consistent hash ring. Build a new one to change
// membership; readers can share a *Ring without locks.
type Ring struct {
	vnodes int
	nodes  []string // sorted, distinct
	points []point  // sorted by hash
}

// New builds a ring of the given nodes, each with vnodes virtual points.
func New(nodes []string, vnodes int) *Ring {
	if vnodes < 1 {
		vnodes = 1
	}
	seen := map[string]bool{}
	r := &Ring{vnodes: vnodes}
	for _, n := range nodes {
		if n == "" || seen[n] {
			continue
		}
		seen[n] = true
		r.nodes = append(r.nodes, n)
	}
	sort.Strings(r.nodes)
	r.points = make([]point, 0, len(r.nodes)*vnodes)
	for _, n := range r.nodes {
		for v := 0; v < vnodes; v++ {
			r.points = append(r.points, point{Hash(n + "#" + strconv.Itoa(v)), n})
		}
	}
	sort.Slice(r.points, func(i, j int) bool {
		if r.points[i].hash != r.points[j].hash {
			return r.points[i].hash < r.points[j].hash
		}
		return r.points[i].node < r.points[j].node
	})
	return r
}

// Nodes returns the ring's members in sorted order.
func (r *Ring) Nodes() []string { return append([]string(nil), r.nodes...) }

// VNodes returns the number of virtual points per node.
func (r *Ring) VNodes() int { return r.vnodes }

// Len returns the number of physical nodes.
func (r *Ring) Len() int { return len(r.nodes) }

// With returns a new ring with node added.
func (r *Ring) With(node string) *Ring { return New(append(r.Nodes(), node), r.vnodes) }

// Without returns a new ring with node removed.
func (r *Ring) Without(node string) *Ring {
	out := make([]string, 0, len(r.nodes))
	for _, n := range r.nodes {
		if n != node {
			out = append(out, n)
		}
	}
	return New(out, r.vnodes)
}

func (r *Ring) search(h uint64) int {
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	if i == len(r.points) {
		i = 0
	}
	return i
}

// Owner returns the node that owns key (the first replica).
func (r *Ring) Owner(key string) string {
	if len(r.points) == 0 {
		return ""
	}
	return r.points[r.search(Hash(key))].node
}

// Preference returns up to n distinct nodes responsible for key, in order.
func (r *Ring) Preference(key string, n int) []string {
	return r.PreferenceForHash(Hash(key), n)
}

// PreferenceForHash is Preference for an already hashed key.
func (r *Ring) PreferenceForHash(h uint64, n int) []string {
	if len(r.points) == 0 || n <= 0 {
		return nil
	}
	if n > len(r.nodes) {
		n = len(r.nodes)
	}
	out := make([]string, 0, n)
	i := r.search(h)
	for steps := 0; len(out) < n && steps < len(r.points); steps++ {
		p := r.points[(i+steps)%len(r.points)]
		dup := false
		for _, o := range out {
			if o == p.node {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, p.node)
		}
	}
	return out
}

// Arc is a slice of the ring (Start, End] owned by Node.
type Arc struct {
	Start uint64 `json:"start"`
	End   uint64 `json:"end"`
	Node  string `json:"node"`
}

// Arcs returns every arc of the ring, for dashboards and ownership maps.
func (r *Ring) Arcs() []Arc {
	out := make([]Arc, 0, len(r.points))
	for i, p := range r.points {
		prev := r.points[(i-1+len(r.points))%len(r.points)].hash
		out = append(out, Arc{Start: prev, End: p.hash, Node: p.node})
	}
	return out
}

// Ownership returns each node's share of the circle as the primary owner.
func (r *Ring) Ownership() map[string]float64 {
	out := map[string]float64{}
	if len(r.points) == 0 {
		return out
	}
	const full = float64(1<<63) * 2
	for _, a := range r.Arcs() {
		span := a.End - a.Start // wraps correctly in uint64 arithmetic
		if len(r.points) == 1 {
			out[a.Node] = 1
			continue
		}
		out[a.Node] += float64(span) / full
	}
	return out
}

func (r *Ring) String() string {
	return fmt.Sprintf("ring{nodes=%d vnodes=%d}", len(r.nodes), r.vnodes)
}
