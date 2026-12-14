package cluster

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

// TestChaosNoAcknowledgedWriteIsLost runs 3,000 operations against a
// 5-node cluster while one node at a time crashes and comes back and 2% of
// all messages are dropped. Every write that was acknowledged must still be
// readable at the end, and once repair has run, every replica must agree.
func TestChaosNoAcknowledgedWriteIsLost(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test")
	}
	tc := newCluster(t, 5, Config{N: 3, R: 2, W: 2, Suspect: 1})
	rng := rand.New(rand.NewSource(42))
	tc.net.SetDrop(0.02)

	// For each key, the outcomes a read may legally return: the last
	// acknowledged write, plus any later write that failed its quorum, since
	// a failed write may still have landed on one replica (as in Dynamo).
	// "" stands for deleted.
	allowed := map[string]map[string]bool{}
	ack := func(k, v string) { allowed[k] = map[string]bool{v: true} }
	maybe := func(k, v string) {
		if allowed[k] == nil {
			allowed[k] = map[string]bool{}
		}
		allowed[k][v] = true
	}
	var ok, failed int
	down := ""
	for i := 0; i < 3000; i++ {
		if i%250 == 0 { // rotate which node is down
			if down != "" {
				tc.net.Restore(down)
			}
			down = tc.ids[rng.Intn(len(tc.ids))]
			tc.net.Crash(down)
			tc.heartbeat()
		}
		k := fmt.Sprintf("acct:%d", rng.Intn(400))
		coord := tc.liveNot(down)
		if rng.Intn(10) == 0 {
			if _, err := coord.Delete(ctx, k); err == nil {
				ack(k, "")
				ok++
			} else {
				maybe(k, "")
				failed++
			}
			continue
		}
		v := fmt.Sprintf("v%d", i)
		if _, err := coord.Put(ctx, k, []byte(v)); err == nil {
			ack(k, v)
			ok++
		} else if errors.Is(err, ErrQuorum) {
			maybe(k, v)
			failed++
		} else {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	tc.net.Restore(down)
	tc.net.SetDrop(0)
	tc.heartbeat()
	for _, n := range tc.nodes {
		n.DeliverHints()
	}
	tc.antiEntropyUntilQuiet()

	t.Logf("%d writes acknowledged, %d refused for lack of quorum", ok, failed)
	if float64(ok)/float64(ok+failed) < 0.95 {
		t.Fatalf("only %d of %d writes succeeded with one node down", ok, ok+failed)
	}
	r, _ := tc.node("n1").Ring()
	for k, ok := range allowed {
		res, err := tc.node("n1").Get(ctx, k)
		got := string(res.Value)
		if errors.Is(err, ErrNotFound) {
			got = ""
		} else if err != nil {
			t.Fatalf("read %s: %v", k, err)
		}
		if !ok[got] {
			t.Fatalf("%s reads %q, which was never the latest acknowledged value", k, got)
		}
		// Replicas converge to one version.
		var first string
		for i, p := range r.Preference(k, 3) {
			rec, _ := tc.node(p).store.Get(k)
			got := fmt.Sprintf("%d/%s/%v", rec.TS, rec.Writer, rec.Tombstone)
			if i == 0 {
				first = got
			} else if got != first {
				t.Fatalf("replicas of %s disagree after repair: %s vs %s", k, first, got)
			}
		}
	}
}
