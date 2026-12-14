package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func rec(k, v string, ts uint64) Record {
	return Record{Key: k, Value: []byte(v), TS: ts, Writer: "n1"}
}

func TestNewerVersionWins(t *testing.T) {
	e, _ := Open(Options{})
	if ok, _ := e.Apply(rec("a", "v2", 20)); !ok {
		t.Fatal("first write should apply")
	}
	if ok, _ := e.Apply(rec("a", "v1", 10)); ok {
		t.Fatal("older write must not overwrite a newer one")
	}
	if ok, _ := e.Apply(rec("a", "v2", 20)); ok {
		t.Fatal("re-applying the same version must be a no-op")
	}
	got, _ := e.Get("a")
	if string(got.Value) != "v2" {
		t.Fatalf("got %q", got.Value)
	}
	// Same timestamp: the writer id breaks the tie the same way everywhere.
	b := Record{Key: "a", Value: []byte("from-n2"), TS: 20, Writer: "n2"}
	if ok, _ := e.Apply(b); !ok {
		t.Fatal("tie should go to the larger writer id")
	}
}

func TestRecoveryReplaysLog(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(Options{Dir: dir, Sync: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		e.Apply(rec(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i), uint64(i+1)))
	}
	e.Apply(Record{Key: "k5", TS: 5000, Writer: "n1", Tombstone: true})
	e.Close()

	e2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	if e2.Recovered != 1001 || e2.Len() != 1000 || e2.LiveLen() != 999 {
		t.Fatalf("recovered=%d len=%d live=%d", e2.Recovered, e2.Len(), e2.LiveLen())
	}
	if r, _ := e2.Get("k5"); !r.Tombstone {
		t.Fatal("delete did not survive restart")
	}
	if r, _ := e2.Get("k999"); string(r.Value) != "v999" {
		t.Fatalf("got %q", r.Value)
	}
}

func TestTornTailIsCutOff(t *testing.T) {
	dir := t.TempDir()
	e, _ := Open(Options{Dir: dir, Sync: SyncAlways})
	for i := 0; i < 10; i++ {
		e.Apply(rec(fmt.Sprintf("k%d", i), "value", uint64(i+1)))
	}
	e.Close()
	path := filepath.Join(dir, logName)
	st, _ := os.Stat(path)
	// Simulate a crash in the middle of writing the last record.
	if err := os.Truncate(path, st.Size()-5); err != nil {
		t.Fatal(err)
	}
	e2, err := Open(Options{Dir: dir, Sync: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	if e2.Recovered != 9 || e2.Truncated == 0 {
		t.Fatalf("recovered=%d truncated=%d", e2.Recovered, e2.Truncated)
	}
	// The store keeps working after the cut: new writes land after the good prefix.
	e2.Apply(rec("new", "x", 100))
	e2.Close()
	e3, _ := Open(Options{Dir: dir})
	defer e3.Close()
	if e3.Recovered != 10 || e3.Truncated != 0 {
		t.Fatalf("after reopen recovered=%d truncated=%d", e3.Recovered, e3.Truncated)
	}
}

func TestCorruptRecordStopsReplay(t *testing.T) {
	dir := t.TempDir()
	e, _ := Open(Options{Dir: dir, Sync: SyncAlways})
	for i := 0; i < 5; i++ {
		e.Apply(rec(fmt.Sprintf("k%d", i), "value", uint64(i+1)))
	}
	e.Close()
	path := filepath.Join(dir, logName)
	b, _ := os.ReadFile(path)
	b[len(b)-3] ^= 0xff // flip bits inside the last record's payload
	os.WriteFile(path, b, 0o644)
	e2, _ := Open(Options{Dir: dir})
	defer e2.Close()
	if e2.Recovered != 4 {
		t.Fatalf("checksum should reject the damaged record, recovered %d", e2.Recovered)
	}
}

func TestCompactionShrinksLogAndDropsOldTombstones(t *testing.T) {
	dir := t.TempDir()
	e, _ := Open(Options{Dir: dir, Sync: SyncNever, TombstoneGrace: time.Second})
	now := uint64(time.Now().UnixMilli())
	for round := 0; round < 20; round++ {
		for i := 0; i < 100; i++ {
			e.Apply(rec(fmt.Sprintf("k%d", i), fmt.Sprintf("round-%d", round), (now<<16)+uint64(round*1000+i)))
		}
	}
	old := (now - 5000) << 16
	e.Apply(Record{Key: "gone", TS: old, Writer: "n1", Tombstone: true})
	before := e.LogSize()
	dropped, err := e.Compact(now)
	if err != nil {
		t.Fatal(err)
	}
	if dropped != 1 {
		t.Fatalf("dropped %d tombstones", dropped)
	}
	if e.LogSize() >= before/10 {
		t.Fatalf("log %d -> %d bytes, expected at least 10x smaller", before, e.LogSize())
	}
	e.Apply(rec("after", "x", (now<<16)+999999))
	e.Close()
	e2, _ := Open(Options{Dir: dir})
	defer e2.Close()
	if e2.Len() != 101 {
		t.Fatalf("after compaction and reopen want 101 keys, got %d", e2.Len())
	}
	if r, _ := e2.Get("k7"); string(r.Value) != "round-19" {
		t.Fatalf("got %q", r.Value)
	}
}

func TestDeleteIfKeepsNewerWrites(t *testing.T) {
	e, _ := Open(Options{})
	r1 := rec("a", "v1", 1)
	e.Apply(r1)
	e.Apply(rec("a", "v2", 2))
	if e.DeleteIf(r1) {
		t.Fatal("must not drop a key that changed since the snapshot")
	}
	r2, _ := e.Get("a")
	if !e.DeleteIf(r2) {
		t.Fatal("should drop an unchanged key")
	}
}

func BenchmarkApplySyncNever(b *testing.B) {
	e, _ := Open(Options{Dir: b.TempDir(), Sync: SyncNever})
	defer e.Close()
	v := make([]byte, 100)
	for i := 0; i < b.N; i++ {
		e.Apply(Record{Key: fmt.Sprintf("k%d", i), Value: v, TS: uint64(i + 1), Writer: "n1"})
	}
}
