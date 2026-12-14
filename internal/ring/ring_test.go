package ring

import (
	"fmt"
	"math"
	"testing"
)

func names(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("node-%d", i+1)
	}
	return out
}

func TestHashIsStable(t *testing.T) {
	// The ring must place keys the same way on every machine and run.
	if got := Hash("user:42"); got != Hash("user:42") {
		t.Fatal("hash not deterministic")
	}
	if Hash("a") == Hash("b") {
		t.Fatal("trivial collision")
	}
	// Pinned, so an accidental change to Hash (which would move every key
	// in an existing cluster) fails the build.
	if fmt.Sprintf("%x", Hash("ringstore")) != pinned {
		t.Fatalf("Hash changed: %x", Hash("ringstore"))
	}
}

const pinned = "7719f57c77d0b766"

func TestPreferenceDistinctAndOrdered(t *testing.T) {
	r := New(names(5), 64)
	for i := 0; i < 2000; i++ {
		key := fmt.Sprintf("k%d", i)
		p := r.Preference(key, 3)
		if len(p) != 3 {
			t.Fatalf("want 3 replicas, got %v", p)
		}
		if p[0] != r.Owner(key) {
			t.Fatalf("first replica %s is not owner %s", p[0], r.Owner(key))
		}
		seen := map[string]bool{}
		for _, n := range p {
			if seen[n] {
				t.Fatalf("duplicate node in %v", p)
			}
			seen[n] = true
		}
	}
	if got := r.Preference("x", 9); len(got) != 5 {
		t.Fatalf("asking for more replicas than nodes should return all nodes, got %v", got)
	}
}

func TestEmptyRing(t *testing.T) {
	r := New(nil, 16)
	if r.Owner("k") != "" || r.Preference("k", 3) != nil {
		t.Fatal("empty ring should own nothing")
	}
}

func spread(r *Ring, keys int) (maxOverMean float64) {
	counts := map[string]int{}
	for i := 0; i < keys; i++ {
		counts[r.Owner(fmt.Sprintf("key-%d", i))]++
	}
	mean := float64(keys) / float64(r.Len())
	mx := 0
	for _, c := range counts {
		mx = max(mx, c)
	}
	return float64(mx) / mean
}

func TestVirtualNodesBalanceLoad(t *testing.T) {
	one := spread(New(names(10), 1), 100000)
	many := spread(New(names(10), 256), 100000)
	if many > 1.2 {
		t.Fatalf("with 256 vnodes the busiest node should hold under 1.2x the mean, got %.2f", many)
	}
	if one < many {
		t.Fatalf("1 vnode (%.2f) should balance worse than 256 (%.2f)", one, many)
	}
}

func TestAddingANodeMovesAboutOneNth(t *testing.T) {
	before := New(names(5), 128)
	after := before.With("node-6")
	const keys = 50000
	moved := 0
	for i := 0; i < keys; i++ {
		k := fmt.Sprintf("key-%d", i)
		a, b := before.Owner(k), after.Owner(k)
		if a != b {
			moved++
			if b != "node-6" {
				t.Fatalf("key %s moved between old nodes %s -> %s", k, a, b)
			}
		}
	}
	frac := float64(moved) / keys
	if math.Abs(frac-1.0/6) > 0.04 {
		t.Fatalf("expected about 1/6 of keys to move, moved %.3f", frac)
	}
}

func TestRemovingANodeOnlyMovesItsKeys(t *testing.T) {
	before := New(names(6), 128)
	after := before.Without("node-3")
	for i := 0; i < 20000; i++ {
		k := fmt.Sprintf("key-%d", i)
		if a := before.Owner(k); a != "node-3" && a != after.Owner(k) {
			t.Fatalf("key %s moved off a surviving node", k)
		}
	}
}

func TestOwnershipSumsToOne(t *testing.T) {
	r := New(names(7), 64)
	sum := 0.0
	for _, v := range r.Ownership() {
		sum += v
	}
	if math.Abs(sum-1) > 1e-9 {
		t.Fatalf("ownership sums to %v", sum)
	}
}

func BenchmarkPreference(b *testing.B) {
	r := New(names(10), 128)
	for i := 0; i < b.N; i++ {
		r.Preference("user:12345", 3)
	}
}
