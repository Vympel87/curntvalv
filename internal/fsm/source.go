package fsm

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/Vympel87/curntvalv/internal/gtid"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

// SourceState is the ingest position of the source (design D3, D35).
// It changes only by applying TxBatch entries, so the events and the
// checkpoint are always consistent.
type SourceState struct {
	// CommitLSN is the commit LSN of the last transaction stored completely.
	CommitLSN uint64
	// EndLSN is the end LSN of that commit record; what may be acknowledged
	// to Postgres.
	EndLSN uint64
	// PartialLSN is non-zero while a large transaction is stored only in
	// part; PartialNextSeq is the sequence number of its next event.
	PartialLSN     uint64
	PartialNextSeq uint32
	// Anomalies counts batches that did not continue the stored position and
	// were therefore ignored. The source never produces them; a non-zero
	// value means a bug and is reported loudly.
	Anomalies uint64
	// SystemID and Timeline identify the Postgres cluster and timeline the
	// position belongs to (design D7); 0 until a batch carrying them is
	// stored (batches of v0.2 do not).
	SystemID uint64
	Timeline uint32
	// MySQL is set once a MySQL source stored a position (design D35).
	// GTIDSet is then the transactions read so far, in MySQL's canonical
	// text form, CommitLSN and EndLSN count transactions, and PartialGTID
	// is the transaction PartialLSN belongs to.
	MySQL       bool
	GTIDSet     string
	PartialGTID string
}

// SourceReset returns the reset of a batch made by an operator's source
// reset, or nil for an ordinary batch.
func SourceReset(tb *pb.TxBatch) *pb.SourceReset {
	evs := tb.GetEvents()
	if len(evs) != 1 || evs[0].GetOp() != pb.Op_OP_SOURCE_RESET {
		return nil
	}
	return evs[0].GetSourceReset()
}

var marshalOpts = proto.MarshalOptions{Deterministic: true}

// EncodeTxBatch returns the log payload for a transaction batch.
func EncodeTxBatch(tb *pb.TxBatch) ([]byte, error) {
	body, err := marshalOpts.Marshal(tb)
	if err != nil {
		return nil, fmt.Errorf("fsm: encode tx batch: %w", err)
	}
	return append([]byte{byte(KindTxBatch)}, body...), nil
}

// DecodeTxBatch decodes a log payload made by EncodeTxBatch. ok is false if
// the payload is of another kind.
func DecodeTxBatch(b []byte) (tb *pb.TxBatch, ok bool, err error) {
	if len(b) == 0 || Kind(b[0]) != KindTxBatch {
		return nil, false, nil
	}
	tb = &pb.TxBatch{}
	if err := proto.Unmarshal(b[1:], tb); err != nil {
		return nil, true, fmt.Errorf("%w: tx batch: %v", ErrCorrupt, err)
	}
	return tb, true, nil
}

// SchemaID returns the content-derived id of a schema: the first 8 bytes of
// the SHA-256 of its deterministic encoding without the id field.
func SchemaID(s *pb.Schema) uint64 {
	c := proto.Clone(s).(*pb.Schema)
	c.Id = 0
	b, err := marshalOpts.Marshal(c)
	if err != nil {
		// Marshal of a valid message cannot fail.
		return 0
	}
	sum := sha256.Sum256(b)
	return max(binary.BigEndian.Uint64(sum[:8]), 1)
}

// applyTxBatch advances the source position. A batch must continue exactly
// where the stored position ends: the next part of the partial transaction,
// or the first part of a newer one, from the same Postgres cluster. Anything
// else is counted as an anomaly and ignored. Ignoring (instead of failing)
// is deterministic on every node and avoids a poison entry that would stop
// the cluster forever.
//
// A source reset replaces the position whatever it was: ingest continues
// with transactions after the reset's LSN, of the reset's cluster.
func (f *FSM) applyTxBatch(index uint64, b []byte) error {
	tb := &pb.TxBatch{}
	if err := proto.Unmarshal(b, tb); err != nil {
		return fmt.Errorf("%w: tx batch: %v", ErrCorrupt, err)
	}
	s := &f.src
	if tb.GetGtid() != "" || tb.GtidSet != nil {
		f.applyMySQLBatch(index, tb)
		return nil
	}
	if s.MySQL {
		s.Anomalies++ // a Postgres batch for a MySQL position
		return nil
	}
	if r := SourceReset(tb); r != nil {
		// Commit LSN lsn-1, as for any position without a transaction: one
		// that commits exactly at lsn is still to come.
		s.CommitLSN, s.EndLSN = max(r.GetLsn(), 1)-1, r.GetLsn()
		s.PartialLSN, s.PartialNextSeq = 0, 0
		s.SystemID, s.Timeline = r.GetSystemId(), r.GetTimeline()
		f.lastChange = index
		return nil
	}
	var ok bool
	if s.PartialLSN != 0 {
		ok = tb.GetCommitLsn() == s.PartialLSN && tb.GetFirstSeq() == s.PartialNextSeq
	} else {
		ok = tb.GetCommitLsn() > s.CommitLSN && tb.GetFirstSeq() == 0
	}
	if sys := tb.GetSystemId(); sys != 0 && s.SystemID != 0 && sys != s.SystemID {
		ok = false // another Postgres cluster: only a reset may switch
	}
	if !ok {
		s.Anomalies++
		return nil
	}
	if tb.GetSystemId() != 0 {
		s.SystemID, s.Timeline = tb.GetSystemId(), tb.GetTimeline()
	}
	f.storeEvents(index, tb)
	if ch := tb.GetBackfill(); ch != nil && tb.GetFinal() {
		f.applyBackfillChunk(index, ch, len(tb.GetEvents()))
	}
	if tb.GetFinal() {
		s.CommitLSN, s.EndLSN = tb.GetCommitLsn(), tb.GetEndLsn()
		s.PartialLSN, s.PartialNextSeq = 0, 0
	} else {
		s.PartialLSN = tb.GetCommitLsn()
		s.PartialNextSeq = tb.GetFirstSeq() + uint32(len(tb.GetEvents()))
	}
	return nil
}

// storeEvents records the schemas a batch brings and that it changed rows.
func (f *FSM) storeEvents(index uint64, tb *pb.TxBatch) {
	if len(tb.GetEvents()) > 0 {
		f.lastChange = index
	}
	for _, sc := range tb.GetSchemas() {
		if _, known := f.schemas[sc.GetId()]; !known {
			f.schemas[sc.GetId()] = sc
		}
	}
}

// applyMySQLBatch advances a MySQL or MariaDB position (designs D35,
// D38). Like Postgres batches, a batch must continue the stored position
// exactly; the counter in commit_lsn keeps batches in order and the GTID
// position keeps a transaction from being stored twice. A batch with
// gtid_set only moves the position past transactions without captured
// changes; the new position must contain the stored one. A position holds
// GTIDs of one flavor, decided by the first one stored.
func (f *FSM) applyMySQLBatch(index uint64, tb *pb.TxBatch) {
	s := &f.src
	if r := SourceReset(tb); r != nil && tb.GtidSet != nil {
		// An operator's reset (design D37) replaces the position whatever
		// it was, like a Postgres one.
		pos, err := gtid.ParsePos(tb.GetGtidSet())
		if err != nil || s.SystemID != 0 {
			s.Anomalies++
			return
		}
		f.gtids = pos
		s.MySQL, s.GTIDSet = true, pos.String()
		s.CommitLSN, s.EndLSN = tb.GetCommitLsn(), tb.GetEndLsn()
		s.PartialLSN, s.PartialNextSeq, s.PartialGTID = 0, 0, ""
		f.lastChange = index
		return
	}
	ok := s.SystemID == 0 // never on a Postgres position
	g := tb.GetGtid()
	switch {
	case tb.GtidSet != nil:
		pos, err := gtid.ParsePos(tb.GetGtidSet())
		ok = ok && err == nil && g == "" && len(tb.GetEvents()) == 0 && tb.GetFinal() &&
			s.PartialLSN == 0 && tb.GetCommitLsn() > s.CommitLSN && pos.ContainsPos(f.gtids)
		if !ok {
			s.Anomalies++
			return
		}
		f.gtids = pos
		s.MySQL, s.GTIDSet = true, pos.String()
		s.CommitLSN, s.EndLSN = tb.GetCommitLsn(), tb.GetEndLsn()
		return
	default:
		fl := gtid.FlavorOf(g)
		ok = ok && gtid.ValidGTID(g) && (f.gtids.Flavor() == gtid.Unknown || f.gtids.Flavor() == fl)
		if ok {
			g = canonicalGTID(g)
		}
		if s.PartialLSN != 0 {
			ok = ok && tb.GetCommitLsn() == s.PartialLSN && tb.GetFirstSeq() == s.PartialNextSeq && g == s.PartialGTID
		} else {
			ok = ok && tb.GetCommitLsn() > s.CommitLSN && tb.GetFirstSeq() == 0 && !f.gtids.Contains(g)
		}
	}
	if !ok {
		s.Anomalies++
		return
	}
	f.storeEvents(index, tb)
	if ch := tb.GetBackfill(); ch != nil && tb.GetFinal() {
		f.applyBackfillChunk(index, ch, len(tb.GetEvents()))
	}
	if tb.GetFinal() {
		f.gtids.Add(g) // valid and of the position's flavor, checked above
		s.MySQL, s.GTIDSet = true, f.gtids.String()
		s.CommitLSN, s.EndLSN = tb.GetCommitLsn(), tb.GetEndLsn()
		s.PartialLSN, s.PartialNextSeq, s.PartialGTID = 0, 0, ""
	} else {
		s.MySQL, s.PartialLSN, s.PartialGTID = true, tb.GetCommitLsn(), g
		s.PartialNextSeq = tb.GetFirstSeq() + uint32(len(tb.GetEvents()))
	}
}

// canonicalGTID returns a valid GTID in its canonical form.
func canonicalGTID(g string) string {
	if gtid.FlavorOf(g) == gtid.MySQL {
		x, _ := gtid.ParseGTID(g)
		return x.String()
	}
	x, _ := gtid.ParseMariaGTID(g)
	return x.String()
}

// Source returns the current ingest position.
func (f *FSM) Source() SourceState {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.src
}

// Schema returns the stored schema with the given id.
func (f *FSM) Schema(id uint64) (*pb.Schema, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.schemas[id]
	return s, ok
}

// TableSchema returns a stored schema of the table namespace.name: of all
// its definitions, the one with the highest id, so every node returns the
// same one.
func (f *FSM) TableSchema(namespace, name string) (*pb.Schema, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var best *pb.Schema
	for id, s := range f.schemas {
		if s.GetNamespace() == namespace && s.GetName() == name && (best == nil || id > best.GetId()) {
			best = s
		}
	}
	return best, best != nil
}

// HasSchema reports whether a schema id is stored.
func (f *FSM) HasSchema(id uint64) bool {
	_, ok := f.Schema(id)
	return ok
}
