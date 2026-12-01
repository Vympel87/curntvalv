// Package fsm is curntValv's replicated state machine. It receives committed
// Raft entries and keeps the cluster metadata (design D1, D5): a key-value
// map, the Postgres source position, the schema registry, sink offsets and
// backfills.
//
// Every normal Raft entry carries an envelope:
//
//	| kind uint8 | body |
//
// KindMeta bodies are metadata commands. KindTxBatch bodies are protobuf
// pb.TxBatch messages: the row changes of one Postgres transaction (or a
// part of it) together with the source position they advance to.
package fsm

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/Vympel87/curntvalv/internal/gtid"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
	"github.com/Vympel87/curntvalv/internal/raft"
)

// Kind is the type of a log entry payload.
type Kind uint8

const (
	KindMeta    Kind = 1
	KindTxBatch Kind = 2
)

type op uint8

const (
	opPut          op = 1
	opDelete       op = 2
	opSinkOffset   op = 3
	opSinkReset    op = 4
	opBackfill     op = 5
	opSubscription op = 6
	opSinkSkip     op = 7
)

const (
	// MaxKeySize is the longest allowed key in bytes.
	MaxKeySize = 1 << 10
	// MaxValueSize is the largest allowed value in bytes.
	MaxValueSize = 1 << 20

	snapshotVersion = 9
)

var (
	// ErrInvalid is returned for a key or value that may not be stored.
	ErrInvalid = errors.New("fsm: invalid command")
	// ErrCorrupt is returned for an entry or snapshot that cannot be decoded.
	// Only our own code writes them, so this means a bug or bad storage.
	ErrCorrupt = errors.New("fsm: corrupt data")
)

// EncodePut returns the log payload that sets key to value.
func EncodePut(key string, value []byte) ([]byte, error) {
	if err := validate(key, value); err != nil {
		return nil, err
	}
	b := []byte{byte(KindMeta), byte(opPut)}
	b = appendBytes(b, []byte(key))
	return append(b, value...), nil
}

// EncodeDelete returns the log payload that removes key.
func EncodeDelete(key string) ([]byte, error) {
	if err := validate(key, nil); err != nil {
		return nil, err
	}
	b := []byte{byte(KindMeta), byte(opDelete)}
	return appendBytes(b, []byte(key)), nil
}

func validate(key string, value []byte) error {
	switch {
	case key == "":
		return fmt.Errorf("%w: empty key", ErrInvalid)
	case len(key) > MaxKeySize:
		return fmt.Errorf("%w: key longer than %d bytes", ErrInvalid, MaxKeySize)
	case len(value) > MaxValueSize:
		return fmt.Errorf("%w: value larger than %d bytes", ErrInvalid, MaxValueSize)
	}
	return nil
}

func appendBytes(b, v []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(v)))
	return append(b, v...)
}

func readBytes(b []byte) (v, rest []byte, ok bool) {
	n, k := binary.Uvarint(b)
	if k <= 0 || n > uint64(len(b)-k) {
		return nil, nil, false
	}
	return b[k : k+int(n)], b[k+int(n):], true
}

// FSM is the metadata state machine. It implements raft.Applier. Apply,
// Snapshot and Restore are called by the Raft goroutine; Get and the other
// readers may be called concurrently from anywhere.
type FSM struct {
	mu  sync.RWMutex
	kv  map[string][]byte
	src SourceState
	// gtids is the MySQL or MariaDB source position (designs D35, D38):
	// every transaction stored or skipped. src.GTIDSet is its text form, kept in step.
	gtids   gtid.Pos
	schemas map[uint64]*pb.Schema
	sinks   map[string]SinkPosition
	// backfills by table ("namespace.name"), design D17.
	backfills map[string]*pb.Backfill
	// subs are the named subscriptions by name, design D22.
	subs map[string]*pb.Subscription
	// skips are the changes sinks passed over, by sink, design D28.
	skips map[string]SinkSkips
	// lastChange is the index of the last applied entry with row changes.
	lastChange uint64
	applied    uint64
	// changed is closed (and replaced) whenever applied changes.
	changed chan struct{}
}

// New returns an empty state machine.
func New() *FSM {
	return &FSM{kv: map[string][]byte{}, schemas: map[uint64]*pb.Schema{}, sinks: map[string]SinkPosition{},
		backfills: map[string]*pb.Backfill{}, subs: map[string]*pb.Subscription{},
		skips: map[string]SinkSkips{}, changed: make(chan struct{})}
}

// Applied returns the index of the last applied entry and a channel that is
// closed as soon as it changes. Readers use it to wait for new entries
// without polling.
func (f *FSM) Applied() (uint64, <-chan struct{}) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.applied, f.changed
}

// setApplied must be called with f.mu held for writing.
func (f *FSM) setApplied(idx uint64) {
	f.applied = idx
	close(f.changed)
	f.changed = make(chan struct{})
}

// Apply applies one committed entry.
func (f *FSM) Apply(e raft.Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if e.Type == raft.EntryNormal {
		if err := f.applyPayload(e.Index, e.Data); err != nil {
			return fmt.Errorf("fsm: entry %d: %w", e.Index, err)
		}
	}
	f.setApplied(e.Index)
	return nil
}

func (f *FSM) applyPayload(index uint64, b []byte) error {
	if len(b) == 0 {
		return fmt.Errorf("%w: empty payload", ErrCorrupt)
	}
	switch Kind(b[0]) {
	case KindMeta:
		return f.applyMeta(index, b[1:])
	case KindTxBatch:
		return f.applyTxBatch(index, b[1:])
	default:
		return fmt.Errorf("%w: unknown kind %d", ErrCorrupt, b[0])
	}
}

func (f *FSM) applyMeta(index uint64, b []byte) error {
	if len(b) == 0 {
		return fmt.Errorf("%w: empty meta command", ErrCorrupt)
	}
	key, rest, ok := readBytes(b[1:])
	if !ok || len(key) == 0 {
		return fmt.Errorf("%w: bad key", ErrCorrupt)
	}
	switch op(b[0]) {
	case opPut:
		f.kv[string(key)] = slices.Clone(rest)
	case opDelete:
		if len(rest) != 0 {
			return fmt.Errorf("%w: trailing bytes in delete", ErrCorrupt)
		}
		delete(f.kv, string(key))
	case opSinkOffset:
		return f.applySinkOffset(key, rest)
	case opSinkReset:
		return f.applySinkReset(key, rest)
	case opSinkSkip:
		return f.applySinkSkip(key, rest)
	case opBackfill:
		if string(key) != backfillKey {
			return fmt.Errorf("%w: backfill command with key %q", ErrCorrupt, key)
		}
		return f.applyBackfillCommand(index, rest)
	case opSubscription:
		if string(key) != subscriptionKey {
			return fmt.Errorf("%w: subscription command with key %q", ErrCorrupt, key)
		}
		return f.applySubscriptionCommand(index, rest)
	default:
		return fmt.Errorf("%w: unknown meta op %d", ErrCorrupt, b[0])
	}
	return nil
}

// Get returns the value stored under key.
func (f *FSM) Get(key string) ([]byte, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	v, ok := f.kv[key]
	return slices.Clone(v), ok
}

// Keys returns all keys in sorted order.
func (f *FSM) Keys() []string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	keys := make([]string, 0, len(f.kv))
	for k := range f.kv {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// AppliedIndex returns the index of the last applied entry.
func (f *FSM) AppliedIndex() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.applied
}

// Snapshot encodes the whole state. The encoding is deterministic: the same
// state always gives the same bytes.
//
//	| version u8 | applied u64 | count uvarint | (key, value)* |
//	| commit_lsn u64 | end_lsn u64 | partial_lsn u64 | partial_next_seq u32 |
//	| anomalies u64 | system_id u64 | timeline u32 |
//	| schema count uvarint | schema* |
//	| sink count uvarint | (sink name, offset u64, generation u64)* |
//	| last change index u64 |
//	| backfill count uvarint | backfill* |
//	| subscription count uvarint | subscription* |
//	| skip count uvarint | (sink name, total u64, n uvarint, skip*)* |   (v8)
//	| gtid set | partial gtid |                                        (v9)
//
// with keys in sorted order, schemas in id order, sinks in name order, and
// backfills in table order, subscriptions in name order, and each key,
// value, schema, backfill, subscription (protobuf) and sink name
// length-prefixed. A snapshot is written in the oldest version that holds
// its state, so nodes of the previous release can still install it during
// a rolling upgrade: version 9 only with a MySQL source position (design
// D35), else 8 only when sinks skipped changes (design D28), else 7. Version 6 (without subscriptions), 5 (without backfills), 4
// (without system_id and timeline), 3 (sinks without generation) and 2
// (without the sink section) are still restored.
func (f *FSM) Snapshot() ([]byte, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	keys := make([]string, 0, len(f.kv))
	for k := range f.kv {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	b := []byte{snapshotVersion}
	b = binary.LittleEndian.AppendUint64(b, f.applied)
	b = binary.AppendUvarint(b, uint64(len(keys)))
	for _, k := range keys {
		b = appendBytes(b, []byte(k))
		b = appendBytes(b, f.kv[k])
	}
	b = binary.LittleEndian.AppendUint64(b, f.src.CommitLSN)
	b = binary.LittleEndian.AppendUint64(b, f.src.EndLSN)
	b = binary.LittleEndian.AppendUint64(b, f.src.PartialLSN)
	b = binary.LittleEndian.AppendUint32(b, f.src.PartialNextSeq)
	b = binary.LittleEndian.AppendUint64(b, f.src.Anomalies)
	b = binary.LittleEndian.AppendUint64(b, f.src.SystemID)
	b = binary.LittleEndian.AppendUint32(b, f.src.Timeline)
	ids := make([]uint64, 0, len(f.schemas))
	for id := range f.schemas {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	b = binary.AppendUvarint(b, uint64(len(ids)))
	for _, id := range ids {
		sb, err := marshalOpts.Marshal(f.schemas[id])
		if err != nil {
			return nil, fmt.Errorf("fsm: snapshot schema %d: %w", id, err)
		}
		b = appendBytes(b, sb)
	}
	names := make([]string, 0, len(f.sinks))
	for n := range f.sinks {
		names = append(names, n)
	}
	slices.Sort(names)
	b = binary.AppendUvarint(b, uint64(len(names)))
	for _, n := range names {
		b = appendBytes(b, []byte(n))
		b = binary.LittleEndian.AppendUint64(b, f.sinks[n].Offset)
		b = binary.LittleEndian.AppendUint64(b, f.sinks[n].Gen)
	}
	b = binary.LittleEndian.AppendUint64(b, f.lastChange)
	tables := make([]string, 0, len(f.backfills))
	for t := range f.backfills {
		tables = append(tables, t)
	}
	slices.Sort(tables)
	b = binary.AppendUvarint(b, uint64(len(tables)))
	for _, t := range tables {
		bb, err := marshalOpts.Marshal(f.backfills[t])
		if err != nil {
			return nil, fmt.Errorf("fsm: snapshot backfill %s: %w", t, err)
		}
		b = appendBytes(b, bb)
	}
	names = names[:0]
	for n := range f.subs {
		names = append(names, n)
	}
	slices.Sort(names)
	b = binary.AppendUvarint(b, uint64(len(names)))
	for _, n := range names {
		sb, err := marshalOpts.Marshal(f.subs[n])
		if err != nil {
			return nil, fmt.Errorf("fsm: snapshot subscription %s: %w", n, err)
		}
		b = appendBytes(b, sb)
	}
	mysql := f.src.MySQL
	if len(f.skips) == 0 && !mysql {
		b[0] = 7
		return b, nil
	}
	names = names[:0]
	for n := range f.skips {
		names = append(names, n)
	}
	slices.Sort(names)
	b = binary.AppendUvarint(b, uint64(len(names)))
	for _, n := range names {
		sk := f.skips[n]
		b = appendBytes(b, []byte(n))
		b = binary.LittleEndian.AppendUint64(b, sk.Total)
		b = binary.AppendUvarint(b, uint64(len(sk.Recent)))
		for _, s := range sk.Recent {
			sb, err := marshalOpts.Marshal(s)
			if err != nil {
				return nil, fmt.Errorf("fsm: snapshot skip: %w", err)
			}
			b = appendBytes(b, sb)
		}
	}
	if !mysql {
		b[0] = 8
		return b, nil
	}
	b = appendBytes(b, []byte(f.src.GTIDSet))
	b = appendBytes(b, []byte(f.src.PartialGTID))
	return b, nil
}

// Restore replaces the whole state with a snapshot.
func (f *FSM) Restore(b []byte) error {
	if len(b) < 9 || b[0] < 2 || b[0] > snapshotVersion {
		return fmt.Errorf("%w: bad snapshot header", ErrCorrupt)
	}
	applied := binary.LittleEndian.Uint64(b[1:9])
	n, k := binary.Uvarint(b[9:])
	if k <= 0 {
		return fmt.Errorf("%w: bad snapshot count", ErrCorrupt)
	}
	rest := b[9+k:]
	kv := make(map[string][]byte, min(n, 1<<16))
	for range n {
		key, r, ok := readBytes(rest)
		if !ok {
			return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
		}
		val, r, ok := readBytes(r)
		if !ok {
			return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
		}
		kv[string(key)] = slices.Clone(val)
		rest = r
	}
	if len(rest) < 36 {
		return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
	}
	src := SourceState{
		CommitLSN:      binary.LittleEndian.Uint64(rest[0:8]),
		EndLSN:         binary.LittleEndian.Uint64(rest[8:16]),
		PartialLSN:     binary.LittleEndian.Uint64(rest[16:24]),
		PartialNextSeq: binary.LittleEndian.Uint32(rest[24:28]),
		Anomalies:      binary.LittleEndian.Uint64(rest[28:36]),
	}
	rest = rest[36:]
	if b[0] >= 5 {
		if len(rest) < 12 {
			return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
		}
		src.SystemID = binary.LittleEndian.Uint64(rest[0:8])
		src.Timeline = binary.LittleEndian.Uint32(rest[8:12])
		rest = rest[12:]
	}
	ns, k := binary.Uvarint(rest)
	if k <= 0 {
		return fmt.Errorf("%w: bad schema count", ErrCorrupt)
	}
	rest = rest[k:]
	schemas := make(map[uint64]*pb.Schema, min(ns, 1<<16))
	for range ns {
		sb, r, ok := readBytes(rest)
		if !ok {
			return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
		}
		sc := &pb.Schema{}
		if err := proto.Unmarshal(sb, sc); err != nil {
			return fmt.Errorf("%w: snapshot schema: %v", ErrCorrupt, err)
		}
		schemas[sc.GetId()] = sc
		rest = r
	}
	sinks := map[string]SinkPosition{}
	var lastChange uint64
	if b[0] >= 3 {
		nk, k := binary.Uvarint(rest)
		if k <= 0 {
			return fmt.Errorf("%w: bad sink count", ErrCorrupt)
		}
		rest = rest[k:]
		for range nk {
			size := 8
			if b[0] >= 4 {
				size = 16
			}
			name, r, ok := readBytes(rest)
			if !ok || len(r) < size {
				return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
			}
			pos := SinkPosition{Offset: binary.LittleEndian.Uint64(r[:8])}
			if size == 16 {
				pos.Gen = binary.LittleEndian.Uint64(r[8:16])
			}
			sinks[string(name)] = pos
			rest = r[size:]
		}
		if len(rest) < 8 {
			return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
		}
		lastChange, rest = binary.LittleEndian.Uint64(rest[:8]), rest[8:]
	}
	backfills := map[string]*pb.Backfill{}
	if b[0] >= 6 {
		nb, k := binary.Uvarint(rest)
		if k <= 0 {
			return fmt.Errorf("%w: bad backfill count", ErrCorrupt)
		}
		rest = rest[k:]
		for range nb {
			bb, r, ok := readBytes(rest)
			if !ok {
				return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
			}
			bf := &pb.Backfill{}
			if err := proto.Unmarshal(bb, bf); err != nil {
				return fmt.Errorf("%w: snapshot backfill: %v", ErrCorrupt, err)
			}
			backfills[bf.GetTable()] = bf
			rest = r
		}
	}
	subs := map[string]*pb.Subscription{}
	if b[0] >= 7 {
		ns, k := binary.Uvarint(rest)
		if k <= 0 {
			return fmt.Errorf("%w: bad subscription count", ErrCorrupt)
		}
		rest = rest[k:]
		for range ns {
			sb, r, ok := readBytes(rest)
			if !ok {
				return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
			}
			sub := &pb.Subscription{}
			if err := proto.Unmarshal(sb, sub); err != nil {
				return fmt.Errorf("%w: snapshot subscription: %v", ErrCorrupt, err)
			}
			subs[sub.GetName()] = sub
			rest = r
		}
	}
	skips := map[string]SinkSkips{}
	if b[0] >= 8 {
		nk, k := binary.Uvarint(rest)
		if k <= 0 {
			return fmt.Errorf("%w: bad skip count", ErrCorrupt)
		}
		rest = rest[k:]
		for range nk {
			name, r, ok := readBytes(rest)
			if !ok || len(r) < 8 {
				return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
			}
			sk := SinkSkips{Total: binary.LittleEndian.Uint64(r[:8])}
			n, k := binary.Uvarint(r[8:])
			if k <= 0 {
				return fmt.Errorf("%w: bad skip list", ErrCorrupt)
			}
			r = r[8+k:]
			for range n {
				sb, rr, ok := readBytes(r)
				if !ok {
					return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
				}
				s := &pb.SinkSkip{}
				if err := proto.Unmarshal(sb, s); err != nil {
					return fmt.Errorf("%w: snapshot skip: %v", ErrCorrupt, err)
				}
				sk.Recent = append(sk.Recent, s)
				r = rr
			}
			skips[string(name)] = sk
			rest = r
		}
	}
	var gtids gtid.Pos
	if b[0] >= 9 {
		set, r, ok := readBytes(rest)
		if !ok {
			return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
		}
		partial, r, ok := readBytes(r)
		if !ok {
			return fmt.Errorf("%w: truncated snapshot", ErrCorrupt)
		}
		var err error
		if gtids, err = gtid.ParsePos(string(set)); err != nil {
			return fmt.Errorf("%w: snapshot gtid set: %v", ErrCorrupt, err)
		}
		src.MySQL, src.GTIDSet, src.PartialGTID = true, gtids.String(), string(partial)
		rest = r
	}
	if len(rest) != 0 {
		return fmt.Errorf("%w: trailing bytes in snapshot", ErrCorrupt)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gtids = gtids
	f.kv, f.src, f.schemas, f.sinks, f.lastChange, f.backfills, f.subs, f.skips = kv, src, schemas, sinks, lastChange, backfills, subs, skips
	f.setApplied(applied)
	return nil
}
