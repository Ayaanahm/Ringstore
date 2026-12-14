// Package merkle builds hash trees over a set of versioned keys so that two
// replicas can find where they disagree by exchanging a few hashes instead of
// every key.
//
// Keys fall into 2^depth leaf buckets by their ring hash. A leaf's hash
// covers every (key, version) in its bucket; each inner node hashes its two
// children. Equal roots mean equal data. When roots differ, Diff walks down
// only the subtrees whose hashes differ, so a single changed key costs about
// 2*depth comparisons, not one per bucket.
package merkle

import (
	"encoding/binary"
	"hash/fnv"
	"sort"
)

// Entry is a key and its version.
type Entry struct {
	Key       string
	KeyHash   uint64
	TS        uint64
	Writer    string
	Tombstone bool
}

// Tree is a complete binary hash tree stored level by level, leaves last.
type Tree struct {
	Depth  int
	Levels [][]uint64 // Levels[0] is the root, Levels[Depth] the leaves
}

// Bucket returns the leaf an entry with this key hash falls into.
func Bucket(keyHash uint64, depth int) int {
	if depth == 0 {
		return 0
	}
	return int(keyHash >> (64 - depth))
}

func entryHash(e Entry) uint64 {
	h := fnv.New64a()
	h.Write([]byte(e.Key))
	var b [17]byte
	binary.LittleEndian.PutUint64(b[:], e.TS)
	if e.Tombstone {
		b[8] = 1
	}
	h.Write(b[:9])
	h.Write([]byte(e.Writer))
	return h.Sum64()
}

func combine(a, b uint64) uint64 {
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:], a)
	binary.LittleEndian.PutUint64(buf[8:], b)
	h := fnv.New64a()
	h.Write(buf[:])
	return h.Sum64()
}

// Build makes a tree of the given depth (1 to 16) over entries.
func Build(entries []Entry, depth int) *Tree {
	if depth < 0 {
		depth = 0
	}
	if depth > 16 {
		depth = 16
	}
	leaves := make([][]Entry, 1<<depth)
	for _, e := range entries {
		b := Bucket(e.KeyHash, depth)
		leaves[b] = append(leaves[b], e)
	}
	t := &Tree{Depth: depth, Levels: make([][]uint64, depth+1)}
	leafHashes := make([]uint64, len(leaves))
	for i, l := range leaves {
		sort.Slice(l, func(a, b int) bool { return l[a].Key < l[b].Key })
		var h uint64
		for _, e := range l {
			h = combine(h, entryHash(e))
		}
		leafHashes[i] = h
	}
	t.Levels[depth] = leafHashes
	for lv := depth - 1; lv >= 0; lv-- {
		below := t.Levels[lv+1]
		cur := make([]uint64, len(below)/2)
		for i := range cur {
			cur[i] = combine(below[2*i], below[2*i+1])
		}
		t.Levels[lv] = cur
	}
	return t
}

// Root returns the root hash.
func (t *Tree) Root() uint64 { return t.Levels[0][0] }

// Diff returns the leaves where t and o differ, and how many node hashes it
// compared to find them. Both trees must have the same depth.
func (t *Tree) Diff(o *Tree) (leaves []int, compared int) {
	if t.Depth != o.Depth {
		all := make([]int, 1<<t.Depth)
		for i := range all {
			all[i] = i
		}
		return all, 1
	}
	var walk func(level, idx int)
	walk = func(level, idx int) {
		compared++
		if t.Levels[level][idx] == o.Levels[level][idx] {
			return
		}
		if level == t.Depth {
			leaves = append(leaves, idx)
			return
		}
		walk(level+1, 2*idx)
		walk(level+1, 2*idx+1)
	}
	walk(0, 0)
	return leaves, compared
}
