package merkle

import (
	"fmt"
	"testing"

	"github.com/Ayaanahm/ringstore/internal/ring"
)

func set(n int) []Entry {
	out := make([]Entry, n)
	for i := range out {
		k := fmt.Sprintf("key-%d", i)
		out[i] = Entry{Key: k, KeyHash: ring.Hash(k), TS: uint64(i + 1), Writer: "a"}
	}
	return out
}

func TestEqualDataEqualRoots(t *testing.T) {
	a, b := set(5000), set(5000)
	// Order must not matter.
	b[0], b[4999] = b[4999], b[0]
	if Build(a, 10).Root() != Build(b, 10).Root() {
		t.Fatal("same data should give the same root")
	}
}

func TestDiffFindsOnlyChangedBuckets(t *testing.T) {
	a, b := set(5000), set(5000)
	b[123].TS++                     // newer version on one side
	b = append(b[:777], b[778:]...) // a key missing on one side
	ta, tb := Build(a, 10), Build(b, 10)
	leaves, compared := ta.Diff(tb)
	want := map[int]bool{Bucket(a[123].KeyHash, 10): true, Bucket(a[777].KeyHash, 10): true}
	if len(leaves) != len(want) {
		t.Fatalf("diff %v, want buckets %v", leaves, want)
	}
	for _, l := range leaves {
		if !want[l] {
			t.Fatalf("unexpected bucket %d", l)
		}
	}
	// Two differences in a 1024-leaf tree need far fewer than 1024 comparisons.
	if compared > 4*10+1 {
		t.Fatalf("compared %d hashes", compared)
	}
}

func TestTombstoneChangesHash(t *testing.T) {
	a, b := set(10), set(10)
	b[3].Tombstone = true
	if Build(a, 4).Root() == Build(b, 4).Root() {
		t.Fatal("a delete must change the tree")
	}
}
