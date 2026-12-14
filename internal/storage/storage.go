// Package storage is a node's local store: an in-memory map backed by an
// append-only write-ahead log.
//
// Every change is appended to the log as a length-prefixed, CRC32-checked
// record before it is applied to the map. On start the log is replayed; a
// record torn by a crash (short or with a bad checksum) ends the replay and is
// cut off, so the store always comes back to the last whole write. Compact
// rewrites the log from the live map and drops tombstones older than the
// grace period.
//
// Values are versioned: a write only lands if its (timestamp, writer) version
// is newer than the stored one, which makes applying the same write twice, or
// out of order, harmless. Replication and repair rely on that.
package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Record is one versioned value. A tombstone records a delete.
type Record struct {
	Key       string `json:"key"`
	Value     []byte `json:"value,omitempty"`
	TS        uint64 `json:"ts"`
	Writer    string `json:"writer"`
	Tombstone bool   `json:"tombstone,omitempty"`
}

// Newer reports whether a's version beats b's.
func Newer(a, b Record) bool {
	if a.TS != b.TS {
		return a.TS > b.TS
	}
	return a.Writer > b.Writer
}

// SyncPolicy says when the log is flushed to disk.
type SyncPolicy int

const (
	// SyncAlways fsyncs after every write: slowest, nothing acknowledged is lost.
	SyncAlways SyncPolicy = iota
	// SyncInterval fsyncs in the background every SyncEvery.
	SyncInterval
	// SyncNever leaves flushing to the OS.
	SyncNever
)

// Options configure an Engine.
type Options struct {
	Dir       string // empty for a memory-only store
	Sync      SyncPolicy
	SyncEvery time.Duration // for SyncInterval, default 50ms
	// TombstoneGrace is how long deletes are kept so that replicas that
	// missed them learn about them instead of bringing the value back.
	TombstoneGrace time.Duration
}

// Engine is safe for concurrent use.
type Engine struct {
	opt     Options
	mu      sync.RWMutex
	data    map[string]Record
	logMu   sync.Mutex
	f       *os.File
	w       *bufio.Writer
	logSize int64
	dirty   bool
	stop    chan struct{}
	done    chan struct{}
	// Recovered is how many records were replayed at open.
	Recovered int
	// Truncated is how many bytes of torn log were cut at open.
	Truncated int64
}

const logName = "wal.log"

// Open opens or creates a store.
func Open(opt Options) (*Engine, error) {
	if opt.SyncEvery <= 0 {
		opt.SyncEvery = 50 * time.Millisecond
	}
	if opt.TombstoneGrace <= 0 {
		opt.TombstoneGrace = 10 * time.Minute
	}
	e := &Engine{opt: opt, data: map[string]Record{}}
	if opt.Dir == "" {
		return e, nil
	}
	if err := os.MkdirAll(opt.Dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(opt.Dir, logName)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	good, n, err := replay(f, func(r Record) { e.applyLocked(r) })
	if err != nil {
		f.Close()
		return nil, err
	}
	e.Recovered = n
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if st.Size() > good {
		e.Truncated = st.Size() - good
		if err := f.Truncate(good); err != nil {
			f.Close()
			return nil, err
		}
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	e.f, e.w, e.logSize = f, bufio.NewWriterSize(f, 64<<10), good
	if opt.Sync == SyncInterval {
		e.stop, e.done = make(chan struct{}), make(chan struct{})
		go e.syncLoop()
	}
	return e, nil
}

func (e *Engine) syncLoop() {
	defer close(e.done)
	t := time.NewTicker(e.opt.SyncEvery)
	defer t.Stop()
	for {
		select {
		case <-e.stop:
			return
		case <-t.C:
			e.logMu.Lock()
			if e.dirty {
				_ = e.w.Flush()
				_ = e.f.Sync()
				e.dirty = false
			}
			e.logMu.Unlock()
		}
	}
}

// Close flushes and closes the log.
func (e *Engine) Close() error {
	if e.f == nil {
		return nil
	}
	if e.stop != nil {
		close(e.stop)
		<-e.done
	}
	e.logMu.Lock()
	defer e.logMu.Unlock()
	if err := e.w.Flush(); err != nil {
		return err
	}
	if err := e.f.Sync(); err != nil {
		return err
	}
	err := e.f.Close()
	e.f = nil
	return err
}

func encode(r Record) []byte {
	buf := make([]byte, 0, 32+len(r.Key)+len(r.Writer)+len(r.Value))
	buf = binary.LittleEndian.AppendUint64(buf, r.TS)
	var flags byte
	if r.Tombstone {
		flags = 1
	}
	buf = append(buf, flags)
	buf = binary.AppendUvarint(buf, uint64(len(r.Key)))
	buf = append(buf, r.Key...)
	buf = binary.AppendUvarint(buf, uint64(len(r.Writer)))
	buf = append(buf, r.Writer...)
	buf = binary.AppendUvarint(buf, uint64(len(r.Value)))
	buf = append(buf, r.Value...)
	return buf
}

var errCorrupt = errors.New("corrupt record")

func decode(b []byte) (Record, error) {
	var r Record
	if len(b) < 9 {
		return r, errCorrupt
	}
	r.TS = binary.LittleEndian.Uint64(b)
	r.Tombstone = b[8]&1 == 1
	b = b[9:]
	field := func() ([]byte, error) {
		n, k := binary.Uvarint(b)
		if k <= 0 || uint64(len(b)-k) < n {
			return nil, errCorrupt
		}
		v := b[k : k+int(n)]
		b = b[k+int(n):]
		return v, nil
	}
	key, err := field()
	if err != nil {
		return r, err
	}
	writer, err := field()
	if err != nil {
		return r, err
	}
	val, err := field()
	if err != nil {
		return r, err
	}
	r.Key, r.Writer = string(key), string(writer)
	if len(val) > 0 {
		r.Value = append([]byte(nil), val...)
	}
	return r, nil
}

// frame is [payload length u32][crc32 of payload u32][payload].
func frame(payload []byte) []byte {
	out := make([]byte, 8, 8+len(payload))
	binary.LittleEndian.PutUint32(out, uint32(len(payload)))
	binary.LittleEndian.PutUint32(out[4:], crc32.ChecksumIEEE(payload))
	return append(out, payload...)
}

const maxRecord = 64 << 20

// replay reads whole records and returns the offset just past the last good one.
func replay(f *os.File, apply func(Record)) (good int64, n int, err error) {
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return 0, 0, err
	}
	rd := bufio.NewReaderSize(f, 256<<10)
	hdr := make([]byte, 8)
	for {
		if _, err := io.ReadFull(rd, hdr); err != nil {
			return good, n, nil // clean end or torn header
		}
		size := binary.LittleEndian.Uint32(hdr)
		sum := binary.LittleEndian.Uint32(hdr[4:])
		if size > maxRecord {
			return good, n, nil
		}
		payload := make([]byte, size)
		if _, err := io.ReadFull(rd, payload); err != nil {
			return good, n, nil
		}
		if crc32.ChecksumIEEE(payload) != sum {
			return good, n, nil
		}
		r, err := decode(payload)
		if err != nil {
			return good, n, nil
		}
		apply(r)
		good += int64(8 + size)
		n++
	}
}

func (e *Engine) applyLocked(r Record) bool {
	cur, ok := e.data[r.Key]
	if ok && !Newer(r, cur) {
		return false
	}
	e.data[r.Key] = r
	return true
}

// Apply stores r if it is newer than what is stored, logging it first.
// It reports whether r won.
func (e *Engine) Apply(r Record) (bool, error) {
	e.mu.Lock()
	cur, ok := e.data[r.Key]
	if ok && !Newer(r, cur) {
		e.mu.Unlock()
		return false, nil
	}
	if e.f != nil {
		if err := e.appendLog(r); err != nil {
			e.mu.Unlock()
			return false, err
		}
	}
	e.data[r.Key] = r
	e.mu.Unlock()
	return true, nil
}

func (e *Engine) appendLog(r Record) error {
	e.logMu.Lock()
	defer e.logMu.Unlock()
	if e.f == nil {
		return errors.New("store closed")
	}
	b := frame(encode(r))
	if _, err := e.w.Write(b); err != nil {
		return err
	}
	e.logSize += int64(len(b))
	switch e.opt.Sync {
	case SyncAlways:
		if err := e.w.Flush(); err != nil {
			return err
		}
		return e.f.Sync()
	case SyncInterval:
		e.dirty = true
	case SyncNever:
		return e.w.Flush()
	}
	return nil
}

// Get returns the stored record, tombstones included.
func (e *Engine) Get(key string) (Record, bool) {
	e.mu.RLock()
	r, ok := e.data[key]
	e.mu.RUnlock()
	return r, ok
}

// Len returns how many keys are stored, tombstones included.
func (e *Engine) Len() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.data)
}

// LiveLen returns how many keys are stored, tombstones excluded.
func (e *Engine) LiveLen() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	n := 0
	for _, r := range e.data {
		if !r.Tombstone {
			n++
		}
	}
	return n
}

// Snapshot returns a copy of every record for which keep returns true.
func (e *Engine) Snapshot(keep func(key string) bool) []Record {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]Record, 0, len(e.data)/4)
	for k, r := range e.data {
		if keep == nil || keep(k) {
			out = append(out, r)
		}
	}
	return out
}

// Delete removes a key outright, without a tombstone. It is used to drop
// keys a node no longer owns after handing them off, never for client deletes.
func (e *Engine) Delete(key string) {
	e.mu.Lock()
	delete(e.data, key)
	e.mu.Unlock()
}

// DeleteIf removes the key only if it still holds exactly rec's version, so a
// newer write that arrived meanwhile is kept.
func (e *Engine) DeleteIf(rec Record) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	cur, ok := e.data[rec.Key]
	if !ok || cur.TS != rec.TS || cur.Writer != rec.Writer {
		return false
	}
	delete(e.data, rec.Key)
	return true
}

// LogSize returns the size of the log in bytes.
func (e *Engine) LogSize() int64 {
	e.logMu.Lock()
	defer e.logMu.Unlock()
	return e.logSize
}

// Compact rewrites the log from the live data, dropping tombstones older than
// the grace period and keys removed with Delete. now is in Unix milliseconds.
func (e *Engine) Compact(nowMs uint64) (dropped int, err error) {
	grace := uint64(e.opt.TombstoneGrace.Milliseconds())
	e.mu.Lock()
	defer e.mu.Unlock()
	for k, r := range e.data {
		if r.Tombstone && r.TS>>16+grace < nowMs {
			delete(e.data, k)
			dropped++
		}
	}
	if e.f == nil {
		return dropped, nil
	}
	e.logMu.Lock()
	defer e.logMu.Unlock()
	tmp := filepath.Join(e.opt.Dir, logName+".compact")
	nf, err := os.Create(tmp)
	if err != nil {
		return dropped, err
	}
	w := bufio.NewWriterSize(nf, 256<<10)
	var size int64
	for _, r := range e.data {
		b := frame(encode(r))
		if _, err := w.Write(b); err != nil {
			nf.Close()
			return dropped, err
		}
		size += int64(len(b))
	}
	if err := w.Flush(); err != nil {
		nf.Close()
		return dropped, err
	}
	if err := nf.Sync(); err != nil {
		nf.Close()
		return dropped, err
	}
	if err := e.w.Flush(); err != nil {
		nf.Close()
		return dropped, err
	}
	path := filepath.Join(e.opt.Dir, logName)
	if err := os.Rename(tmp, path); err != nil {
		nf.Close()
		return dropped, err
	}
	if d, err := os.Open(e.opt.Dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
	e.f.Close()
	e.f, e.w, e.logSize = nf, bufio.NewWriterSize(nf, 64<<10), size
	if _, err := nf.Seek(size, io.SeekStart); err != nil {
		return dropped, fmt.Errorf("seek after compaction: %w", err)
	}
	return dropped, nil
}
