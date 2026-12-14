package cluster

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/Ayaanahm/ringstore/internal/ring"
	"github.com/Ayaanahm/ringstore/internal/storage"
)

var ctx = context.Background()

func TestPutGetLandsOnExactlyNReplicas(t *testing.T) {
	tc := newCluster(t, 5, Config{N: 3, R: 2, W: 2})
	res := tc.put("user:42", "hello")
	if res.Acks < 2 {
		t.Fatalf("acks %d", res.Acks)
	}
	settle()
	tc.mustGet("user:42", "hello")
	got, want := tc.holders("user:42"), append([]string(nil), res.Replicas...)
	sort.Strings(want)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("key on %v, preference list %v", got, want)
	}
}

func TestMissingKeyIsNotFound(t *testing.T) {
	tc := newCluster(t, 3, Config{N: 3, R: 2, W: 2})
	if _, err := tc.live().Get(ctx, "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestWritesSurviveOneReplicaDown(t *testing.T) {
	tc := newCluster(t, 3, Config{N: 3, R: 2, W: 2})
	tc.net.Crash("n3")
	for i := 0; i < 50; i++ {
		tc.put(fmt.Sprintf("k%d", i), "v")
	}
	for i := 0; i < 50; i++ {
		tc.mustGet(fmt.Sprintf("k%d", i), "v")
	}
}

func TestQuorumFailsWithTwoOfThreeDown(t *testing.T) {
	tc := newCluster(t, 3, Config{N: 3, R: 2, W: 2})
	tc.net.Crash("n2")
	tc.net.Crash("n3")
	_, err := tc.node("n1").Put(ctx, "k", []byte("v"))
	if !errors.Is(err, ErrQuorum) {
		t.Fatalf("want ErrQuorum, got %v", err)
	}
	if _, err := tc.node("n1").Get(ctx, "k"); !errors.Is(err, ErrQuorum) {
		t.Fatalf("read with 1 of 3 replicas must fail with R=2, got %v", err)
	}
}

func TestReadSeesLatestWriteWhenRPlusWExceedsN(t *testing.T) {
	// Write v1 everywhere, then v2 with one replica down, then read with a
	// different replica down. R+W>N means the read always overlaps v2.
	tc := newCluster(t, 3, Config{N: 3, R: 2, W: 2})
	tc.put("k", "v1")
	settle()
	tc.net.Crash("n1")
	if _, err := tc.node("n2").Put(ctx, "k", []byte("v2")); err != nil {
		t.Fatal(err)
	}
	settle()
	tc.net.Restore("n1")
	tc.net.Crash("n2")
	res, err := tc.node("n1").Get(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if string(res.Value) != "v2" {
		t.Fatalf("read returned %q, want the latest write", res.Value)
	}
}

func TestReadRepairFixesStaleReplica(t *testing.T) {
	tc := newCluster(t, 3, Config{N: 3, R: 3, W: 2})
	tc.put("k", "old")
	settle()
	tc.net.Crash("n3")
	tc.node("n1").Put(ctx, "k", []byte("new"))
	settle()
	// Throw away the hints so only read repair can fix n3.
	for _, n := range tc.nodes {
		for _, h := range n.hints.Snapshot(nil) {
			n.hints.Delete(h.Key)
		}
	}
	tc.net.Restore("n3")
	if r, _ := tc.node("n3").store.Get("k"); string(r.Value) != "old" {
		t.Fatalf("setup: n3 should be stale, has %q", r.Value)
	}
	res, err := tc.node("n1").Get(ctx, "k")
	if err != nil || string(res.Value) != "new" {
		t.Fatalf("get: %v %q", err, res.Value)
	}
	if res.Repaired != 1 {
		t.Fatalf("expected 1 repaired replica, got %d", res.Repaired)
	}
	settle()
	if r, _ := tc.node("n3").store.Get("k"); string(r.Value) != "new" {
		t.Fatalf("n3 still has %q after read repair", r.Value)
	}
}

func TestHintedHandoffCatchesUpARestartedNode(t *testing.T) {
	tc := newCluster(t, 5, Config{N: 3, R: 2, W: 2, Suspect: 1})
	tc.net.Crash("n4")
	tc.heartbeat() // everyone notices n4 is down
	var keys []string
	for i := 0; i < 200; i++ {
		k := fmt.Sprintf("key-%d", i)
		res := tc.put(k, "v")
		for _, r := range res.Replicas {
			if r == "n4" {
				keys = append(keys, k)
			}
		}
	}
	settle()
	if len(keys) == 0 {
		t.Fatal("setup: no key maps to n4")
	}
	held := 0
	for _, n := range tc.nodes {
		held += n.HintCount()
	}
	if held != len(keys) {
		t.Fatalf("%d hints held for %d writes n4 missed", held, len(keys))
	}
	tc.net.Restore("n4")
	tc.heartbeat()
	for _, n := range tc.nodes {
		n.DeliverHints()
	}
	for _, k := range keys {
		if _, ok := tc.node("n4").store.Get(k); !ok {
			t.Fatalf("n4 missing %s after hint delivery", k)
		}
	}
	for _, n := range tc.nodes {
		if n.HintCount() != 0 {
			t.Fatalf("%s still holds %d hints", n.ID(), n.HintCount())
		}
	}
}

func TestAntiEntropyRepairsWhatHintsMissed(t *testing.T) {
	tc := newCluster(t, 4, Config{N: 3, R: 2, W: 2, AEDepth: 8})
	for i := 0; i < 500; i++ {
		tc.put(fmt.Sprintf("k%d", i), "v1")
	}
	settle()
	// n2 loses some data behind everyone's back (a disk restored from an
	// old backup, say): no hint or read will ever mention it.
	lost := 0
	for _, rec := range tc.node("n2").store.Snapshot(nil) {
		if lost < 60 {
			tc.node("n2").store.Delete(rec.Key)
			lost++
		}
	}
	rounds := tc.antiEntropyUntilQuiet()
	if rounds > 3 {
		t.Fatalf("took %d rounds to converge", rounds)
	}
	r, _ := tc.node("n1").Ring()
	for i := 0; i < 500; i++ {
		k := fmt.Sprintf("k%d", i)
		for _, p := range r.Preference(k, 3) {
			if _, ok := tc.node(p).store.Get(k); !ok {
				t.Fatalf("%s missing %s after anti-entropy", p, k)
			}
		}
	}
	// In sync now: a round compares only the root.
	round := tc.node("n1").SyncWith("n2")
	if !round.InSync || round.Compared != 1 {
		t.Fatalf("expected an in-sync round comparing 1 hash, got %+v", round)
	}
}

func TestDeleteDoesNotComeBack(t *testing.T) {
	tc := newCluster(t, 3, Config{N: 3, R: 2, W: 2})
	tc.put("k", "v")
	settle()
	tc.net.Crash("n3")
	if _, err := tc.node("n1").Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	settle()
	for _, n := range tc.nodes { // no hints: the stale copy must lose on its own
		for _, h := range n.hints.Snapshot(nil) {
			n.hints.Delete(h.Key)
		}
	}
	tc.net.Restore("n3")
	if r, _ := tc.node("n3").store.Get("k"); r.Tombstone {
		t.Fatal("setup: n3 should still have the value")
	}
	// Reads from any pair, and anti-entropy, must side with the tombstone.
	for _, a := range []string{"n1", "n2", "n3"} {
		if _, err := tc.node(a).Get(ctx, "k"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("read via %s: %v", a, err)
		}
	}
	tc.antiEntropyUntilQuiet()
	for _, id := range tc.ids {
		if r, _ := tc.node(id).store.Get("k"); !r.Tombstone {
			t.Fatalf("%s resurrected the deleted value", id)
		}
	}
}

func checkPlacement(t *testing.T, tc *testCluster, keys []string) {
	t.Helper()
	r, _ := tc.live().Ring()
	for _, k := range keys {
		want := r.Preference(k, tc.cfg.N)
		sort.Strings(want)
		if got := tc.holders(k); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("key %s on %v, should be on %v", k, got, want)
		}
	}
}

func TestJoinMovesOnlyTheNewNodesShare(t *testing.T) {
	tc := newCluster(t, 4, Config{N: 3, R: 2, W: 2})
	var keys []string
	for i := 0; i < 2000; i++ {
		k := fmt.Sprintf("key-%d", i)
		keys = append(keys, k)
		tc.put(k, "v")
	}
	settle()
	n5 := tc.add("n5", nil)
	tc.ids = append(tc.ids, "n5")
	if err := n5.Join(ctx, "n1"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		for _, n := range tc.nodes {
			if _, v := n.Ring(); v != 2 {
				return false
			}
		}
		return true
	})
	for _, n := range tc.nodes {
		n.Rebalance(nil) // idempotent: make sure every node finished its handoff
	}
	checkPlacement(t, tc, keys)
	for _, k := range keys {
		tc.mustGet(k, "v")
	}
	// The new node holds about N/5 of all copies.
	share := float64(tc.node("n5").store.Len()) / float64(len(keys)*3)
	if share < 0.12 || share > 0.28 {
		t.Fatalf("new node holds %.2f of the copies, expected about 0.20", share)
	}
}

func TestLeaveHandsEverythingOff(t *testing.T) {
	tc := newCluster(t, 5, Config{N: 3, R: 2, W: 2})
	var keys []string
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("key-%d", i)
		keys = append(keys, k)
		tc.put(k, "v")
	}
	settle()
	if err := tc.node("n3").Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if tc.node("n3").store.Len() != 0 {
		t.Fatalf("leaving node still holds %d keys", tc.node("n3").store.Len())
	}
	tc.net.Crash("n3") // gone for good
	tc.ids = []string{"n1", "n2", "n4", "n5"}
	checkPlacement(t, tc, keys)
	for _, k := range keys {
		tc.mustGet(k, "v")
	}
}

func TestPartitionMinorityCannotWriteAndHealingConverges(t *testing.T) {
	tc := newCluster(t, 5, Config{N: 3, R: 2, W: 2})
	tc.put("seed", "x")
	// Find a key whose replicas include n1, then cut n1 off.
	r, _ := tc.node("n1").Ring()
	key := ""
	for i := 0; ; i++ {
		k := fmt.Sprintf("p%d", i)
		if contains(r.Preference(k, 3), "n1") {
			key = k
			break
		}
	}
	tc.net.Partition([]string{"n1"}, []string{"n2", "n3", "n4", "n5"})
	if _, err := tc.node("n1").Put(ctx, key, []byte("minority")); !errors.Is(err, ErrQuorum) {
		t.Fatalf("isolated node must not reach a write quorum, got %v", err)
	}
	// A failed write can still sit on the replica that took it (as in Dynamo
	// and Cassandra), so the later majority write must win by timestamp.
	time.Sleep(5 * time.Millisecond)
	if _, err := tc.node("n2").Put(ctx, key, []byte("majority")); err != nil {
		t.Fatalf("majority side should keep working: %v", err)
	}
	tc.net.Heal()
	tc.antiEntropyUntilQuiet()
	for _, p := range r.Preference(key, 3) {
		rec, _ := tc.node(p).store.Get(key)
		if string(rec.Value) != "majority" {
			t.Fatalf("%s has %q after healing", p, rec.Value)
		}
	}
}

func TestStaleRingIsCorrectedByGossip(t *testing.T) {
	tc := newCluster(t, 3, Config{N: 3, R: 2, W: 2})
	tc.node("n1").adoptRing(7, []string{"n1", "n2", "n3"})
	tc.node("n2").Heartbeat()
	if _, v := tc.node("n2").Ring(); v != 7 {
		t.Fatalf("n2 should learn ring v7 from a ping reply, has v%d", v)
	}
}

func TestPausedNodeRefusesWork(t *testing.T) {
	tc := newCluster(t, 2, Config{N: 2, R: 1, W: 1})
	tc.node("n2").Pause()
	if _, err := tc.node("n2").Handle(ctx, "get", []byte(`{"key":"x"}`)); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("paused node should refuse calls, got %v", err)
	}
	if _, err := tc.node("n2").Put(ctx, "x", nil); !errors.Is(err, ErrDown) {
		t.Fatalf("paused node should refuse to coordinate, got %v", err)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

// keep imports used if tests change
var _ = ring.Hash
var _ storage.Record
