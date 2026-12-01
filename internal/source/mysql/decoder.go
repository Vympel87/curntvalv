// Package mysql is the MySQL source (design D35): it reads committed
// transactions from the binlog of a MySQL server with GTIDs and turns them
// into TxBatch log entries, like the Postgres source (design D1, D3).
package mysql

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/go-mysql-org/go-mysql/replication"
	"google.golang.org/protobuf/proto"

	"github.com/Vympel87/curntvalv/internal/fsm"
	"github.com/Vympel87/curntvalv/internal/gtid"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

// Registry tells which table schemas the cluster already stores.
// *fsm.FSM implements it.
type Registry interface {
	HasSchema(id uint64) bool
}

// Limits bound the size of one TxBatch. A transaction that exceeds them is
// split into several batches.
type Limits struct {
	MaxEvents int // default 1000
	MaxBytes  int // default 1 MiB (encoded events)
}

func (l Limits) withDefaults() Limits {
	if l.MaxEvents <= 0 {
		l.MaxEvents = 1000
	}
	if l.MaxBytes <= 0 {
		l.MaxBytes = 1 << 20
	}
	return l
}

var (
	// ErrConfig means MySQL is not set up for curntValv.
	ErrConfig = errors.New("mysql: server is not configured for change capture")
	// ErrProtocol means the binlog did not look as expected.
	ErrProtocol = errors.New("mysql: unexpected binlog event")
	// ErrPartialLost means a partly stored transaction was not sent again
	// first. Its remaining changes cannot be recovered.
	ErrPartialLost = errors.New("mysql: partly stored transaction was not resent by the server")
)

// truncateRe matches the statement MySQL logs for TRUNCATE TABLE.
var truncateRe = regexp.MustCompile("(?is)^\\s*truncate\\s+(?:table\\s+)?((?:`[^`]+`|[^\\s.`;]+)(?:\\.(?:`[^`]+`|[^\\s.`;]+))?)\\s*;?\\s*$")

// Lookup returns a stored schema of a table, for a TRUNCATE of a table
// whose rows the session has not seen; nil if the log has none, and then
// no reader knows the table and the TRUNCATE is not stored.
type Lookup func(db, table string) *pb.Schema

// decoder turns binlog events into TxBatches. Transactions get consecutive
// numbers in commit_lsn, continuing the stored position; a partly stored
// transaction continues where it stopped, so the log gets every event
// exactly once. Not safe for concurrent use.
type decoder struct {
	reg     Registry
	limits  Limits
	capture *Filter
	lookup  Lookup
	// bf is the backfill window (design D36); nil without backfills. wm is
	// the watermark table ("db.table") and wmTables its binlog table ids,
	// with the index of the mark column.
	bf       *window
	wm       string
	wmTables map[uint64]int

	tables map[uint64]*table // by binlog table id, captured tables only
	byName map[string]*table // latest definition per "db.table"
	sent   map[uint64]bool   // schemas already put in a batch

	// Position.
	next           uint64   // commit_lsn of the next stored transaction
	seen           gtid.Pos // stored, plus every transaction read since
	dirty          bool     // seen has transactions stored nowhere yet
	partialLSN     uint64
	partialNextSeq uint32
	partialGTID    string

	// Current transaction.
	inTx      bool
	began     bool   // a BEGIN query: ends with XID or COMMIT
	g         string // the transaction's GTID, canonical
	timeUs    int64
	skip      bool   // already stored
	skipUntil uint32 // events with a lower seq are already stored
	resuming  bool   // the partly stored transaction
	emitted   bool   // a batch of this transaction was returned
	seq       uint32
	batch     *pb.TxBatch
	size      int
}

func newDecoder(reg Registry, limits Limits, capture *Filter, lookup Lookup, pos fsm.SourceState) (*decoder, error) {
	stored, err := gtid.ParsePos(pos.GTIDSet)
	if err != nil {
		return nil, fmt.Errorf("mysql: stored position: %w", err)
	}
	return &decoder{
		reg: reg, limits: limits.withDefaults(), capture: capture, lookup: lookup,
		tables: map[uint64]*table{}, byName: map[string]*table{}, sent: map[uint64]bool{}, wmTables: map[uint64]int{},
		// A partly stored transaction has a number past the last complete one.
		next: max(pos.CommitLSN, pos.PartialLSN) + 1, seen: stored,
		partialLSN: pos.PartialLSN, partialNextSeq: pos.PartialNextSeq, partialGTID: pos.PartialGTID,
	}, nil
}

// handle processes one event and returns the batches that are ready, in
// order. A batch must be stored before the next one is.
func (d *decoder) handle(ev *replication.BinlogEvent) ([]*pb.TxBatch, error) {
	switch e := ev.Event.(type) {
	case *replication.GTIDEvent:
		return nil, d.begin(e, ev.Header.Timestamp)
	case *replication.TableMapEvent:
		return nil, d.tableMap(e)
	case *replication.RowsEvent:
		return d.rows(ev.Header.EventType, e)
	case *replication.XIDEvent:
		return d.commit()
	case *replication.QueryEvent:
		return d.query(e)
	case *replication.TransactionPayloadEvent:
		var out []*pb.TxBatch
		for _, inner := range e.Events {
			bs, err := d.handle(inner)
			if err != nil {
				return nil, err
			}
			out = append(out, bs...)
		}
		return out, nil
	case *replication.MariadbGTIDEvent:
		// The GTID event begins the transaction; a standalone one (DDL, or
		// a statement on a non-transactional table) has no XID.
		return nil, d.beginTx(e.GTID.String(), int64(ev.Header.Timestamp)*1_000_000, !e.IsStandalone())
	}
	// Rotate, format description, previous GTIDs, heartbeats and the rest
	// carry nothing we store.
	return nil, nil
}

func (d *decoder) begin(e *replication.GTIDEvent, headerTime uint32) error {
	if d.inTx {
		return fmt.Errorf("%w: GTID inside a transaction", ErrProtocol)
	}
	if e.Tag.String() != "" {
		return fmt.Errorf("%w: tagged GTIDs are not supported", ErrConfig)
	}
	g, err := gtid.ParseGTID(fmt.Sprintf("%s:%d", formatUUID(e.SID), e.GNO))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrProtocol, err)
	}
	timeUs := int64(e.OriginalCommitTimestamp)
	if timeUs == 0 {
		timeUs = int64(headerTime) * 1_000_000
	}
	// MySQL begins a transaction with a BEGIN query after the GTID.
	return d.beginTx(g.String(), timeUs, false)
}

// beginTx starts the transaction g (canonical). began is true when the
// transaction already began, as a MariaDB GTID event says.
func (d *decoder) beginTx(g string, timeUs int64, began bool) error {
	if d.inTx {
		return fmt.Errorf("%w: GTID inside a transaction", ErrProtocol)
	}
	if !gtid.ValidGTID(g) {
		return fmt.Errorf("%w: gtid %q", ErrProtocol, g)
	}
	if f := d.seen.Flavor(); f != gtid.Unknown && f != gtid.FlavorOf(g) {
		return fmt.Errorf("%w: a %s GTID %s for a %s position", ErrDiverged, gtid.FlavorOf(g), g, f)
	}
	d.inTx, d.began, d.g, d.timeUs = true, began, g, timeUs
	d.emitted, d.seq, d.size = false, 0, 0
	d.skip = d.seen.Contains(g)
	d.resuming, d.skipUntil = !d.skip && g == d.partialGTID, 0
	if d.resuming {
		d.skipUntil = d.partialNextSeq
	}
	d.batch = &pb.TxBatch{CommitTimeUs: d.timeUs, Gtid: g}
	return nil
}

// formatUUID formats a 16-byte server UUID.
func formatUUID(b []byte) string {
	if len(b) != 16 {
		return ""
	}
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (d *decoder) tableMap(e *replication.TableMapEvent) error {
	if d.wm != "" && string(e.Schema)+"."+string(e.Table) == d.wm {
		delete(d.tables, e.TableID)
		d.wmTables[e.TableID] = slices.Index(e.ColumnNameString(), "mark")
		return nil
	}
	delete(d.wmTables, e.TableID)
	if !d.capture.Match(string(e.Schema), string(e.Table)) {
		delete(d.tables, e.TableID)
		return nil
	}
	t, err := newTable(e)
	if err != nil {
		return err
	}
	if old := d.tables[e.TableID]; old != nil && old.schema.GetId() == t.schema.GetId() {
		return nil
	}
	d.tables[e.TableID] = t
	d.byName[string(e.Schema)+"."+string(e.Table)] = t
	return nil
}

func (d *decoder) rows(et replication.EventType, e *replication.RowsEvent) ([]*pb.TxBatch, error) {
	if !d.inTx {
		return nil, fmt.Errorf("%w: rows outside a transaction", ErrProtocol)
	}
	if col, ok := d.wmTables[e.TableID]; ok {
		return nil, d.watermarkRows(et, e, col)
	}
	t := d.tables[e.TableID]
	if t == nil {
		return nil, nil // not captured
	}
	name := t.schema.GetNamespace() + "." + t.schema.GetName()
	var out []*pb.TxBatch
	add := func(op pb.Op, before, after []any) error {
		ev := &pb.Event{SchemaId: t.schema.GetId(), Op: op}
		var err error
		if before != nil {
			if ev.Before, err = t.row(before); err != nil {
				return err
			}
		}
		if after != nil {
			if ev.After, err = t.row(after); err != nil {
				return err
			}
		}
		if d.bf != nil {
			d.bf.observe(name, t.schema, ev.Before, ev.After)
		}
		b, err := d.event(t.schema, ev)
		if b != nil {
			out = append(out, b)
		}
		return err
	}
	switch et {
	case replication.WRITE_ROWS_EVENTv0, replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
		for _, r := range e.Rows {
			if err := add(pb.Op_OP_INSERT, nil, r); err != nil {
				return nil, err
			}
		}
	case replication.DELETE_ROWS_EVENTv0, replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		for _, r := range e.Rows {
			if err := add(pb.Op_OP_DELETE, r, nil); err != nil {
				return nil, err
			}
		}
	case replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2,
		replication.PARTIAL_UPDATE_ROWS_EVENT:
		if len(e.Rows)%2 != 0 {
			return nil, fmt.Errorf("%w: update with %d row images", ErrProtocol, len(e.Rows))
		}
		for i := 0; i < len(e.Rows); i += 2 {
			if err := add(pb.Op_OP_UPDATE, e.Rows[i], e.Rows[i+1]); err != nil {
				return nil, err
			}
		}
	default:
		return nil, fmt.Errorf("%w: rows event %s", ErrProtocol, et)
	}
	return out, nil
}

// event adds one change to the current transaction and returns a batch if
// the transaction must be split here.
func (d *decoder) event(s *pb.Schema, ev *pb.Event) (*pb.TxBatch, error) {
	if d.partialGTID != "" && !d.resuming && !d.skip {
		// Transactions with captured changes are stored in binlog order, so
		// the partly stored one must come before any other of them.
		return nil, fmt.Errorf("%w: transaction %s, got %s with changes first", ErrPartialLost, d.partialGTID, d.g)
	}
	seq := d.seq
	d.seq++
	if d.skip || seq < d.skipUntil {
		return nil, nil
	}
	if len(d.batch.Events) == 0 {
		d.batch.FirstSeq = seq
	}
	if !d.sent[s.GetId()] && !d.reg.HasSchema(s.GetId()) {
		d.batch.Schemas = append(d.batch.Schemas, s)
		d.sent[s.GetId()] = true
	}
	d.batch.Events = append(d.batch.Events, ev)
	d.size += proto.Size(ev)
	if len(d.batch.Events) < d.limits.MaxEvents && d.size < d.limits.MaxBytes {
		return nil, nil
	}
	full := d.batch
	d.number(full)
	d.emitted = true
	d.batch = &pb.TxBatch{CommitLsn: full.CommitLsn, EndLsn: full.EndLsn, CommitTimeUs: full.CommitTimeUs, Gtid: full.Gtid}
	d.size = 0
	return full, nil
}

// number gives the transaction its commit_lsn when its first batch is
// returned: the stored one when it continues a partly stored transaction,
// else the next free number.
func (d *decoder) number(b *pb.TxBatch) {
	if b.CommitLsn != 0 {
		return
	}
	if d.resuming {
		b.CommitLsn = d.partialLSN
	} else {
		b.CommitLsn = d.next
		d.next++
	}
	b.EndLsn = b.CommitLsn
}

func (d *decoder) query(e *replication.QueryEvent) ([]*pb.TxBatch, error) {
	q := strings.TrimSpace(string(e.Query))
	switch {
	case strings.EqualFold(q, "BEGIN"):
		if !d.inTx {
			return nil, fmt.Errorf("%w: BEGIN without a GTID (gtid_mode must be ON)", ErrConfig)
		}
		d.began = true
		return nil, nil
	case strings.EqualFold(q, "COMMIT"):
		return d.commit()
	}
	if !d.inTx {
		return nil, fmt.Errorf("%w: statement without a GTID (gtid_mode must be ON)", ErrConfig)
	}
	if d.began {
		// A statement inside a transaction (e.g. on a temporary table) is
		// not a change of a captured table.
		return nil, nil
	}
	// A DDL statement is a transaction of its own.
	m := truncateRe.FindStringSubmatch(q)
	if m == nil && d.bf != nil {
		// Which table a statement changes is not known without parsing it.
		d.bf.fail("DDL while the chunk was read")
	}
	if m != nil {
		db, name := splitName(m[1], string(e.Schema))
		if d.bf != nil {
			d.bf.observe(db+"."+name, nil)
		}
		if d.capture.Match(db, name) {
			var s *pb.Schema
			if t := d.byName[db+"."+name]; t != nil {
				s = t.schema
			} else if d.lookup != nil {
				s = d.lookup(db, name)
			}
			if s != nil {
				out, err := d.event(s, &pb.Event{SchemaId: s.GetId(), Op: pb.Op_OP_TRUNCATE})
				if err != nil {
					return nil, err
				}
				bs, err := d.commit()
				if out != nil {
					bs = append([]*pb.TxBatch{out}, bs...)
				}
				return bs, err
			}
		}
	}
	return d.commit()
}

// splitName splits a possibly qualified, possibly quoted table name.
func splitName(s, defaultDB string) (db, name string) {
	unquote := func(p string) string {
		if len(p) >= 2 && p[0] == '`' && p[len(p)-1] == '`' {
			return strings.ReplaceAll(p[1:len(p)-1], "``", "`")
		}
		return p
	}
	// A dot inside backticks is part of the name.
	inQuote := false
	for i, c := range s {
		switch {
		case c == '`':
			inQuote = !inQuote
		case c == '.' && !inQuote:
			return unquote(s[:i]), unquote(s[i+1:])
		}
	}
	return defaultDB, unquote(s)
}

func (d *decoder) commit() ([]*pb.TxBatch, error) {
	if !d.inTx {
		return nil, fmt.Errorf("%w: commit outside a transaction", ErrProtocol)
	}
	d.inTx = false
	b := d.batch
	d.batch = nil
	if d.skip {
		return nil, nil
	}
	if d.resuming && d.seq < d.skipUntil {
		return nil, fmt.Errorf("%w: transaction %s has %d changes, but %d are stored", ErrPartialLost, d.g, d.seq, d.skipUntil)
	}
	if err := d.seen.Add(d.g); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrProtocol, err)
	}
	if !d.emitted && len(b.Events) == 0 && !d.resuming && b.Backfill == nil {
		// Nothing captured: stored later with a position batch.
		d.dirty = true
		return nil, nil
	}
	if len(b.Events) == 0 {
		b.FirstSeq = d.seq
	}
	d.number(b)
	b.Final = true
	if d.resuming {
		d.partialLSN, d.partialNextSeq, d.partialGTID = 0, 0, ""
		d.resuming = false
	}
	return []*pb.TxBatch{b}, nil
}

// watermarkRows handles a write to the watermark table: the new mark.
func (d *decoder) watermarkRows(et replication.EventType, e *replication.RowsEvent, col int) error {
	if !d.inTx {
		return fmt.Errorf("%w: rows outside a transaction", ErrProtocol)
	}
	var marks [][]any
	switch et {
	case replication.WRITE_ROWS_EVENTv0, replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
		marks = e.Rows
	case replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2:
		for i := 1; i < len(e.Rows); i += 2 {
			marks = append(marks, e.Rows[i])
		}
	}
	for _, row := range marks {
		if col < 0 || col >= len(row) {
			continue
		}
		var mark string
		switch v := row[col].(type) {
		case string:
			mark = v
		case []byte:
			mark = string(v)
		}
		if err := d.watermark(mark); err != nil {
			return err
		}
	}
	return nil
}

// watermark handles a backfill watermark. At a chunk's high watermark its
// rows become the events of this transaction, which holds nothing else: it
// is the reader's own write. The reader keeps a chunk within the batch
// limits, so it is never split.
func (d *decoder) watermark(mark string) error {
	if d.bf == nil {
		return nil
	}
	c := d.bf.watermark(mark)
	if c == nil {
		return nil
	}
	if d.skip || d.resuming || d.emitted || len(d.batch.Events) > 0 || d.partialGTID != "" {
		c.outcome <- "high watermark in a transaction with other changes"
		return nil
	}
	if t := d.byName[c.table]; t != nil && t.schema.GetId() != c.schema.GetId() {
		c.outcome <- "the table's definition changed"
		return nil
	}
	evs := c.events()
	if s := c.schema; len(evs) > 0 && !d.sent[s.GetId()] && !d.reg.HasSchema(s.GetId()) {
		d.batch.Schemas = append(d.batch.Schemas, s)
		d.sent[s.GetId()] = true
	}
	d.batch.FirstSeq = d.seq
	d.batch.Events = evs
	d.seq += uint32(len(evs))
	d.batch.Backfill = &pb.BackfillChunk{Table: c.table, Id: c.id, AfterKey: c.afterKey, LastKey: c.lastKey, Done: c.done}
	c.outcome <- ""
	return nil
}

// takePosition returns a batch that stores the transactions read without
// captured changes, if there are any and the position may move now.
func (d *decoder) takePosition() *pb.TxBatch {
	if !d.dirty || d.inTx || d.partialGTID != "" {
		return nil
	}
	d.dirty = false
	n := d.next
	d.next++
	set := d.seen.String()
	return &pb.TxBatch{CommitLsn: n, EndLsn: n, GtidSet: &set, Final: true}
}

// startAt makes set the position of a cluster that stored nothing yet:
// ingest begins after the transactions the server had then.
func (d *decoder) startAt(set gtid.Pos) *pb.TxBatch {
	d.seen = set.Clone()
	d.dirty = true
	return d.takePosition()
}
