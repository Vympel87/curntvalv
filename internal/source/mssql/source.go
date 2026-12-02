// Package mssql captures changes from SQL Server's change data capture
// tables (design D39) into the replicated log.
package mssql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	mssqldb "github.com/microsoft/go-mssqldb"

	"github.com/Vympel87/curntvalv/internal/fsm"
	"github.com/Vympel87/curntvalv/internal/gtid"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
	"github.com/Vympel87/curntvalv/internal/raft"
)

// Node is what the source needs from Raft. *raft.Node implements it.
type Node interface {
	ProposeAsync(ctx context.Context, term uint64, data []byte) (*raft.Proposal, error)
	ReadIndex(ctx context.Context) (uint64, error)
	Status(ctx context.Context) (raft.Status, error)
}

// State reads the stored source position and schemas. *fsm.FSM implements
// it.
type State interface {
	Source() fsm.SourceState
	HasSchema(id uint64) bool
	Backfills() []*pb.Backfill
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

// Config configures the SQL Server source.
type Config struct {
	// URL is sqlserver://user:password@host:port?database=DB, as
	// github.com/microsoft/go-mssqldb takes it.
	URL string
	// Tables are "schema.table" patterns (Filter); empty means every table
	// of the database with a capture instance.
	Tables []string
	// PollInterval is how often the change tables are read. Default 500ms.
	PollInterval time.Duration
	// StatusInterval is how often the position moves past transactions
	// without captured changes. Default 10s.
	StatusInterval time.Duration
	Limits         Limits
	// WatermarkTable is the "schema.table" backfills write their
	// watermarks to (design D40); default DefaultWatermarkTable. It needs a
	// capture instance, which an operator creates.
	WatermarkTable string
	// BackfillInitial starts a backfill of every captured table with a key
	// when the cluster starts from nothing.
	BackfillInitial bool
	Logger          *slog.Logger
}

var (
	// ErrConfig means SQL Server is not set up for curntValv.
	ErrConfig = errors.New("sqlserver: database is not configured for change capture")
	// ErrProtocol means SQL Server returned something the source does not
	// understand.
	ErrProtocol = errors.New("sqlserver: unexpected data")
	// ErrChangesLost means the CDC cleanup removed changes the cluster has
	// not read (design D39).
	ErrChangesLost = errors.New("sqlserver: the change tables no longer have changes the cluster has not read; refusing to continue (changes are lost)")
	// ErrDiverged means the cluster stored a position this database does
	// not have, or a position of another source.
	ErrDiverged = errors.New("sqlserver: the stored position is not one of this database; refusing to continue")
	// ErrPartialLost means the transaction stored in part is gone.
	ErrPartialLost = errors.New("sqlserver: the transaction stored in part is no longer in the change tables")
	// ErrNotFailed is returned by Reset when ingest has not stopped because
	// of its position.
	ErrNotFailed = errors.New("sqlserver: ingest has not stopped because of its position on this node; a source reset is only for that")
)

// Source runs the SQL Server ingest on whichever node is the Raft leader.
type Source struct {
	cfg     Config
	db      string
	capture *Filter
	node    Node
	state   State
	log     *slog.Logger

	mu         sync.Mutex
	health     string // standby, running, retrying, failed
	lastErr    string
	stats      Stats
	failedTerm uint64
	failErr    error // what stopped ingest in failedTerm

	// afterChunkRead runs between reading a backfill chunk and writing its
	// high watermark; tests widen the window with it.
	afterChunkRead func()
}

// Stats count what this node proposed to the log since it started.
type Stats struct {
	Batches      uint64 // log entries proposed, including position-only ones
	Transactions uint64 // transactions with changes, counted at their last batch
	Events       uint64 // row changes
}

// New returns a source. It does no I/O.
func New(cfg Config, node Node, state State) (*Source, error) {
	db, err := checkURL(cfg.URL)
	if err != nil {
		return nil, err
	}
	capture, err := NewFilter(cfg.Tables)
	if err != nil {
		return nil, err
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.StatusInterval <= 0 {
		cfg.StatusInterval = 10 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	cfg.Limits = cfg.Limits.withDefaults()
	if cfg.WatermarkTable == "" {
		cfg.WatermarkTable = DefaultWatermarkTable
	}
	return &Source{cfg: cfg, db: db, capture: capture, node: node, state: state,
		log: cfg.Logger.With("component", "sqlserver-source"), health: "standby"}, nil
}

// Flavor names the source.
func (s *Source) Flavor() string { return "sqlserver" }

// Stats returns the counters.
func (s *Source) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

func (s *Source) count(b *pb.TxBatch) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats.Batches++
	s.stats.Events += uint64(len(b.GetEvents()))
	if b.GetFinal() && (len(b.GetEvents()) > 0 || b.GetFirstSeq() > 0) {
		s.stats.Transactions++
	}
}

// Health reports what the source is doing on this node: "standby" (not the
// leader), "running", "retrying" or "failed", and the last error.
func (s *Source) Health() (state, lastErr string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.health, s.lastErr
}

func (s *Source) setHealth(state string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.health = state
	switch {
	case err != nil:
		s.lastErr = err.Error()
	case state == "running":
		s.lastErr = ""
	}
}

// isFatal reports errors that retrying cannot fix: they need an operator.
func isFatal(err error) bool {
	return errors.Is(err, ErrConfig) || errors.Is(err, ErrChangesLost) || errors.Is(err, ErrDiverged) ||
		errors.Is(err, ErrPartialLost) || errors.Is(err, ErrProtocol)
}

// resettable reports the errors a source reset is for: the stored
// position does not fit the database.
func resettable(err error) bool {
	return errors.Is(err, ErrChangesLost) || errors.Is(err, ErrDiverged) || errors.Is(err, ErrPartialLost)
}

// resetLSN is the position a reset continues after (design D41): the
// newest transaction the database has, not after the stored position
// unless that is past the database's end. After changes the cleanup
// removed the database has none up to the stored position, so this is the
// zero LSN and everything it still has is read; only what is gone is
// skipped. After a position past its end (another database, a restored
// backup) it is the database's current end, as for a new cluster.
func resetLSN(ctx context.Context, db *sql.DB, stored, end gtid.LSN) (gtid.LSN, error) {
	if stored.Compare(end) > 0 {
		stored = end
	}
	return realAt(ctx, db, stored)
}

// Reset moves the source to a position the database can continue from
// (resetLSN) and stores an OP_SOURCE_RESET event with the old and the new
// LSN. It is for a source stopped by its position (ErrChangesLost,
// ErrDiverged, ErrPartialLost) and works only on the leader whose source
// failed in the current term. Changes between the two positions may be
// missing or repeated; the event tells sinks and subscribers so. Ingest
// starts again afterwards.
func (s *Source) Reset(ctx context.Context) (uint64, *pb.SourceReset, error) {
	st, err := s.node.Status(ctx)
	if err != nil {
		return 0, nil, err
	}
	if st.State != raft.StateLeader {
		return 0, nil, &raft.NotLeaderError{Leader: st.Leader}
	}
	s.mu.Lock()
	if s.health != "failed" || s.failedTerm != st.Term || !resettable(s.failErr) {
		s.mu.Unlock()
		return 0, nil, ErrNotFailed
	}
	reason := s.lastErr
	s.health = "resetting"
	s.mu.Unlock()

	idx, r, err := s.reset(ctx, st.Term, reason)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.health = "failed" // keep the error that stopped ingest
		return 0, nil, err
	}
	s.failedTerm, s.failErr, s.health, s.lastErr = 0, nil, "standby", ""
	s.log.Warn("source reset: ingest continues with what the database has", "previous", r.GetPreviousGtidSet(),
		"lsn", r.GetGtidSet(), "index", idx)
	return idx, r, nil
}

func (s *Source) reset(ctx context.Context, term uint64, reason string) (uint64, *pb.SourceReset, error) {
	if _, err := s.node.ReadIndex(ctx); err != nil {
		return 0, nil, err
	}
	pos := s.state.Source()
	stored, err := gtid.ParseLSN(pos.GTIDSet)
	if !pos.MySQL || err != nil {
		return 0, nil, ErrNotFailed // not a SQL Server position: nothing to reset to
	}
	db, err := s.open(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer db.Close()
	st := &stream{db: db}
	end, err := st.maxLSN(ctx)
	if err != nil {
		return 0, nil, err
	}
	if end == nil {
		return 0, nil, errNoCapture
	}
	l, err := resetLSN(ctx, db, stored, *end)
	if err != nil {
		return 0, nil, err
	}
	to := l.String()
	n := max(pos.CommitLSN, pos.PartialLSN) + 1
	r := &pb.SourceReset{PreviousLsn: pos.CommitLSN, Lsn: n, Reason: reason, PreviousGtidSet: pos.GTIDSet, GtidSet: to}
	tb := &pb.TxBatch{CommitLsn: n, EndLsn: n, Final: true, CommitTimeUs: time.Now().UnixMicro(), GtidSet: &to,
		Events: []*pb.Event{{Op: pb.Op_OP_SOURCE_RESET, SourceReset: r}}}
	data, err := fsm.EncodeTxBatch(tb)
	if err != nil {
		return 0, nil, err
	}
	p, err := s.node.ProposeAsync(ctx, term, data)
	if err != nil {
		return 0, nil, err
	}
	idx, err := p.Wait(ctx)
	if err != nil {
		return 0, nil, err
	}
	return idx, r, nil
}

// Run ingests while this node is the leader, until ctx is cancelled. When
// leadership moves away the session stops; transient errors are retried
// with backoff. A fatal error stops ingest on this node until leadership
// changes or the process restarts.
func (s *Source) Run(ctx context.Context) error {
	const poll = 200 * time.Millisecond
	backoff := time.Second
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(poll):
		}
		st, err := s.node.Status(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, raft.ErrStopped) {
				return nil
			}
			continue
		}
		if st.State != raft.StateLeader {
			s.mu.Lock()
			if s.health != "resetting" {
				s.health = "standby"
			}
			s.mu.Unlock()
			continue
		}
		s.mu.Lock()
		failed := st.Term == s.failedTerm
		s.mu.Unlock()
		if failed {
			continue
		}
		err = s.whileLeader(ctx, st.Term)
		switch {
		case ctx.Err() != nil:
			return nil
		case err == nil, errors.Is(err, errNotLeader):
			backoff = time.Second
			s.setHealth("standby", nil)
		case isFatal(err):
			s.mu.Lock()
			s.failedTerm, s.failErr = st.Term, err
			s.mu.Unlock()
			s.setHealth("failed", err)
			if resettable(err) {
				s.log.Error("ingest stopped; to accept the gap and continue with what the database has, run `curntvalv source reset --to-server` (design D41)", "err", err)
			} else {
				s.log.Error("ingest stopped; fix the cause and restart the node or move leadership", "err", err)
			}
		default:
			s.setHealth("retrying", err)
			s.log.Warn("ingest interrupted, retrying", "err", err, "retry_in", backoff)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, 30*time.Second)
		}
	}
}

var (
	errNotLeader = errors.New("sqlserver: no longer the leader")
	errNoCapture = errors.New("sqlserver: the capture job has not recorded anything yet (is SQL Server Agent running?)")
)

// whileLeader runs one session and cancels it as soon as this node stops
// being the leader of term.
func (s *Source) whileLeader(ctx context.Context, term uint64) error {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.session(sctx, term) }()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
				return errNotLeader
			}
			return err
		case <-tick.C:
			st, err := s.node.Status(ctx)
			if err != nil || st.State != raft.StateLeader || st.Term != term {
				cancel()
				<-done
				return errNotLeader
			}
		}
	}
}

// open connects to the database.
func (s *Source) open(ctx context.Context) (*sql.DB, error) {
	connector, err := mssqldb.NewConnector(s.cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrConfig, err)
	}
	db := sql.OpenDB(connector)
	pctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := db.PingContext(pctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("sqlserver: connect to %s: %w", Redact(s.cfg.URL), err)
	}
	return db, nil
}

// Check connects to SQL Server and checks that the database is set up for
// curntValv. A setup problem matches ErrConfig and says how to fix it.
func Check(ctx context.Context, rawURL string) error {
	s, err := New(Config{URL: rawURL}, nil, nil)
	if err != nil {
		return err
	}
	db, err := s.open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := checkDatabase(ctx, db); err != nil {
		return err
	}
	_, err = listInstances(ctx, db)
	return err
}

// checkDatabase checks that CDC is enabled for the database.
func checkDatabase(ctx context.Context, db *sql.DB) error {
	var enabled bool
	var name string
	err := db.QueryRowContext(ctx, "SELECT name, is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()").Scan(&name, &enabled)
	if err != nil {
		return fmt.Errorf("sqlserver: read the database settings: %w", err)
	}
	if !enabled {
		return fmt.Errorf("%w: change data capture is off for database %s (EXEC sys.sp_cdc_enable_db, then sys.sp_cdc_enable_table for each table)", ErrConfig, name)
	}
	return nil
}

// instance is a capture instance (design D39): the changes of one table
// from start on, with the columns it was created with.
type instance struct {
	name          string
	schema, table string
	start         gtid.LSN
	keys          []string
	columns       []string // captured columns
}

// listInstances reads the capture instances the login may read.
func listInstances(ctx context.Context, db *sql.DB) ([]instance, error) {
	rows, err := db.QueryContext(ctx, "EXEC sys.sp_cdc_help_change_data_capture")
	if err != nil {
		return nil, fmt.Errorf("sqlserver: list capture instances: %w", err)
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("sqlserver: list capture instances: %w", err)
	}
	idx := map[string]int{}
	for i, n := range names {
		idx[n] = i
	}
	for _, n := range []string{"source_schema", "source_table", "capture_instance", "start_lsn", "index_name", "index_column_list", "captured_column_list"} {
		if _, ok := idx[n]; !ok {
			return nil, fmt.Errorf("%w: sp_cdc_help_change_data_capture has no column %s", ErrProtocol, n)
		}
	}
	var out []instance
	for rows.Next() {
		vals := make([]any, len(names))
		ptrs := make([]any, len(names))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("sqlserver: list capture instances: %w", err)
		}
		str := func(n string) string {
			switch v := vals[idx[n]].(type) {
			case string:
				return v
			case []byte:
				return string(v)
			}
			return ""
		}
		in := instance{name: str("capture_instance"), schema: str("source_schema"), table: str("source_table")}
		b, _ := vals[idx["start_lsn"]].([]byte)
		if in.start, err = gtid.LSNOf(b); err != nil {
			return nil, fmt.Errorf("%w: start_lsn of %s: %v", ErrProtocol, in.name, err)
		}
		// Without a key index, index_column_list repeats the previous
		// row's list (seen on SQL Server 2022): only index_name tells.
		if str("index_name") != "" {
			in.keys = splitColumnList(str("index_column_list"))
		}
		in.columns = splitColumnList(str("captured_column_list"))
		out = append(out, in)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlserver: list capture instances: %w", err)
	}
	return out, nil
}

// splitColumnList splits a column list as sp_cdc_help_change_data_capture
// writes it: "[id], [other]".
func splitColumnList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if strings.HasPrefix(part, "[") && strings.HasSuffix(part, "]") {
			part = strings.ReplaceAll(part[1:len(part)-1], "]]", "]")
		}
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

// pick chooses the capture instance to read each captured table from, for
// changes from `from` on: of a table's instances (at most two, while its
// definition changes), the newest one that already covers `from`, else the
// oldest. A table enabled for capture after `from` thus starts with its
// first change.
func pick(all []instance, f *Filter, from gtid.LSN) []instance {
	byTable := map[string][]instance{}
	var order []string
	for _, in := range all {
		if !f.Match(in.schema, in.table) {
			continue
		}
		k := in.schema + "." + in.table
		if _, ok := byTable[k]; !ok {
			order = append(order, k)
		}
		byTable[k] = append(byTable[k], in)
	}
	var out []instance
	for _, k := range order {
		ins := byTable[k]
		best := -1
		for i, in := range ins {
			if in.start.Compare(from) <= 0 && (best < 0 || in.start.Compare(ins[best].start) > 0) {
				best = i
			}
		}
		if best < 0 {
			for i, in := range ins {
				if best < 0 || in.start.Compare(ins[best].start) < 0 {
					best = i
				}
			}
		}
		out = append(out, ins[best])
	}
	return out
}

// next returns the LSN after l.
func next(l gtid.LSN) gtid.LSN {
	for i := len(l) - 1; i >= 0; i-- {
		l[i]++
		if l[i] != 0 {
			break
		}
	}
	return l
}

// session connects to SQL Server and stores changes in the log, as leader
// of term, until an error happens or ctx is cancelled.
func (s *Source) session(ctx context.Context, term uint64) error {
	// The state machine must reflect everything committed so far, and this
	// node must still be the leader, before the position is read.
	if _, err := s.node.ReadIndex(ctx); err != nil {
		return err
	}
	pos := s.state.Source()
	if !pos.MySQL && (pos.CommitLSN != 0 || pos.PartialLSN != 0 || pos.SystemID != 0) {
		return fmt.Errorf("%w: the cluster holds changes of a Postgres source; one cluster reads one source", ErrDiverged)
	}
	stored, err := gtid.ParsePos(pos.GTIDSet)
	if err != nil {
		return fmt.Errorf("%w: stored position: %v", ErrProtocol, err)
	}
	if pos.MySQL && stored.Flavor() != gtid.MSSQL {
		return fmt.Errorf("%w: the cluster holds changes of a %s source; one cluster reads one source", ErrDiverged, stored.Flavor())
	}
	db, err := s.open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := checkDatabase(ctx, db); err != nil {
		return err
	}
	st := &stream{src: s, term: term, db: db, tables: map[string]*table{}, sent: map[uint64]bool{}}
	st.counter = max(pos.CommitLSN, pos.PartialLSN)
	defer st.drain(ctx)
	maxLSN, err := st.maxLSN(ctx)
	if err != nil {
		return err
	}
	if !pos.MySQL {
		// A new cluster starts after what the change tables have now. The
		// start is stored before anything is read, so a later session
		// never starts at a newer "now" and skips what this one read.
		// The capture job of a database just enabled records its first
		// LSN after a scan or two; wait for it at the poll interval rather
		// than retrying with a growing backoff.
		for warned := false; maxLSN == nil; {
			if !warned {
				warned = true
				s.setHealth("retrying", errNoCapture)
				s.log.Warn("waiting for the capture job", "err", errNoCapture)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(s.cfg.PollInterval):
			}
			if maxLSN, err = st.maxLSN(ctx); err != nil {
				return err
			}
		}
		// The start is the newest transaction, not maxLSN itself, which may
		// be a scan marker of the capture job that it later deletes (design
		// D39): stored positions are transactions. Enabling a table is
		// one, so a database with a capture instance has one soon.
		start, err := realAt(ctx, db, *maxLSN)
		for err == nil && start.IsZero() {
			s.setHealth("retrying", errNoCapture)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(s.cfg.PollInterval):
			}
			if maxLSN, err = st.maxLSN(ctx); err == nil && maxLSN != nil {
				start, err = realAt(ctx, db, *maxLSN)
			}
		}
		if err != nil {
			return err
		}
		st.counter++
		if err := st.propose(ctx, &pb.TxBatch{CommitLsn: st.counter, EndLsn: st.counter, GtidSet: ptr(start.String()), Final: true}); err != nil {
			return err
		}
		if err := st.settle(ctx, true); err != nil {
			return err
		}
		stored = gtid.PosOfLSN(start)
		s.log.Info("new cluster: capturing changes after the database's current position", "lsn", start.String())
		if err := s.queueInitial(ctx, db, term); err != nil {
			return err
		}
	} else if maxLSN == nil || stored.LSN().Compare(*maxLSN) > 0 {
		have := "nothing"
		if maxLSN != nil {
			have = maxLSN.String()
		}
		return fmt.Errorf("%w: stored %s, the change tables end at %s", ErrDiverged, stored, have)
	}
	st.pos = stored.LSN()
	st.proposed, st.real = st.pos, st.pos
	if pos.PartialGTID != "" {
		p, err := gtid.ParseLSN(pos.PartialGTID)
		if err != nil {
			return fmt.Errorf("%w: stored partial transaction: %v", ErrProtocol, err)
		}
		st.partial, st.partialSeq, st.partialCounter = &p, pos.PartialNextSeq, pos.PartialLSN
	}
	// Backfills run beside the stream for as long as it lasts.
	st.bf = &window{}
	bctx, cancel := context.WithCancel(ctx)
	bdone := make(chan struct{})
	go func() { defer close(bdone); s.runBackfills(bctx, db, st.bf, term) }()
	defer func() { cancel(); <-bdone }()
	s.setHealth("running", nil)
	s.log.Info("ingest started", "database", s.db, "tables", s.capture.String(), "from", st.pos.String(),
		"partial_lsn", pos.PartialGTID)
	return st.run(ctx)
}

func ptr[T any](v T) *T { return &v }

// Limits of the proposals a session keeps in flight (design D11).
const (
	maxInFlight      = 128
	maxInFlightBytes = 8 << 20
)

type inFlight struct {
	p    *raft.Proposal
	size int
}

// stream reads the change tables of one session and proposes batches. All
// proposals are for one term, so they form one contiguous run in the log;
// any failed proposal ends the session, and the next one starts from the
// stored position (design D3).
type stream struct {
	src    *Source
	term   uint64
	db     *sql.DB
	queue  []inFlight
	queued int

	counter  uint64   // commit_lsn of the last batch proposed
	pos      gtid.LSN // every transaction up to pos is proposed
	proposed gtid.LSN // the position last proposed as such or by a transaction
	// real is the newest transaction read: pos may be a scan marker of the
	// capture job, which it deletes later; real is in cdc.lsn_time_mapping
	// until the cleanup removes it (zero before any).
	real gtid.LSN
	// partial is the transaction stored in part, and how far.
	partial        *gtid.LSN
	partialSeq     uint32
	partialCounter uint64

	tables map[string]*table // by capture instance
	sent   map[uint64]bool   // schemas proposed in this session
	bf     *window           // the backfill window (design D40)
	// current is the capture instance each table is read from in this
	// range, by "schema.table".
	current map[string]string
}

// drain waits until every proposal has an outcome, so that the next session
// in the same term reads a position that includes them.
func (st *stream) drain(ctx context.Context) {
	for _, f := range st.queue {
		f.p.Wait(context.WithoutCancel(ctx))
	}
}

// settle takes finished proposals off the front of the queue, in order. It
// waits while the queue is over its limits, and with all until it is empty.
func (st *stream) settle(ctx context.Context, all bool) error {
	for len(st.queue) > 0 {
		f := st.queue[0]
		over := len(st.queue) > maxInFlight || st.queued > maxInFlightBytes
		if !all && !over && !f.p.Done() {
			return nil
		}
		if _, err := f.p.Wait(ctx); err != nil {
			return err
		}
		st.queue = st.queue[1:]
		st.queued -= f.size
	}
	return nil
}

func (st *stream) propose(ctx context.Context, tb *pb.TxBatch) error {
	data, err := fsm.EncodeTxBatch(tb)
	if err != nil {
		return err
	}
	p, err := st.src.node.ProposeAsync(ctx, st.term, data)
	if err != nil {
		return err
	}
	st.src.count(tb)
	st.queue = append(st.queue, inFlight{p: p, size: len(data)})
	st.queued += len(data)
	return st.settle(ctx, false)
}

// maxLSN returns the highest LSN the change tables are complete up to, nil
// before the capture job recorded anything.
func (st *stream) maxLSN(ctx context.Context) (*gtid.LSN, error) {
	var b []byte
	if err := st.db.QueryRowContext(ctx, "SELECT sys.fn_cdc_get_max_lsn()").Scan(&b); err != nil {
		return nil, fmt.Errorf("sqlserver: read the max LSN: %w", err)
	}
	if b == nil {
		return nil, nil
	}
	l, err := gtid.LSNOf(b)
	if err != nil {
		return nil, fmt.Errorf("%w: max LSN: %v", ErrProtocol, err)
	}
	if l.IsZero() {
		return nil, nil
	}
	return &l, nil
}

// run polls the change tables until an error.
func (st *stream) run(ctx context.Context) error {
	interval := st.src.cfg.StatusInterval
	nextPosition := time.Now().Add(interval)
	tick := time.NewTicker(st.src.cfg.PollInterval)
	defer tick.Stop()
	for {
		to, err := st.maxLSN(ctx)
		if err != nil {
			return err
		}
		if to != nil && to.Compare(st.pos) > 0 {
			if err := st.read(ctx, *to); err != nil {
				return err
			}
		}
		if time.Now().After(nextPosition) {
			if st.partial == nil && st.pos.Compare(st.proposed) > 0 {
				r, err := realAt(ctx, st.db, st.pos)
				if err != nil {
					return err
				}
				if r.Compare(st.proposed) > 0 {
					st.counter++
					tb := &pb.TxBatch{CommitLsn: st.counter, EndLsn: st.counter, GtidSet: ptr(r.String()), Final: true}
					if err := st.propose(ctx, tb); err != nil {
						return err
					}
					st.proposed = r
					if r.Compare(st.real) > 0 {
						st.real = r
					}
				}
			}
			nextPosition = time.Now().Add(interval)
		}
		// While proposals are in flight, look at them again soon.
		wait := tick.C
		if len(st.queue) > 0 {
			if err := st.settle(ctx, false); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wait:
		}
	}
}

// cursor is the changes of one capture instance in a range, read in
// commit order.
type cursor struct {
	in   instance
	mark int // the watermark table's: index of its mark column, else -1
	t    *table
	rows *sql.Rows
	vals []any // the current row: time, lsn, seqval, operation, update mask, columns
	ok   bool
}

// prefixColumns are the columns of a change query before the captured
// ones: the commit time, __$start_lsn, __$seqval, __$operation and
// __$update_mask.
const prefixColumns = 5

// changeRow is one row of a change function's result.
type changeRow struct {
	lsn, seq gtid.LSN
	op       int64
	at       time.Time
	cols     []any
}

func (c *cursor) advance() error {
	c.ok = c.rows.Next()
	if !c.ok {
		return c.rows.Err()
	}
	ptrs := make([]any, len(c.vals))
	for i := range c.vals {
		ptrs[i] = &c.vals[i]
	}
	return c.rows.Scan(ptrs...)
}

func (c *cursor) current() (changeRow, error) {
	var r changeRow
	var err error
	lsn, _ := c.vals[1].([]byte)
	seq, _ := c.vals[2].([]byte)
	if r.lsn, err = gtid.LSNOf(lsn); err != nil {
		return r, fmt.Errorf("%w: __$start_lsn of %s: %v", ErrProtocol, c.in.name, err)
	}
	if r.seq, err = gtid.LSNOf(seq); err != nil {
		return r, fmt.Errorf("%w: __$seqval of %s: %v", ErrProtocol, c.in.name, err)
	}
	switch op := c.vals[3].(type) {
	case int64:
		r.op = op
	default:
		return r, fmt.Errorf("%w: __$operation %T of %s", ErrProtocol, c.vals[3], c.in.name)
	}
	r.at, _ = c.vals[0].(time.Time)
	r.cols = c.vals[prefixColumns:]
	return r, nil
}

// before reports whether a sorts before b in commit order.
func before(a, b changeRow) bool {
	if c := a.lsn.Compare(b.lsn); c != 0 {
		return c < 0
	}
	if c := a.seq.Compare(b.seq); c != 0 {
		return c < 0
	}
	return a.op < b.op
}

// quoteName quotes an identifier for T-SQL.
func quoteName(s string) string { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }

// read stores every transaction after the position up to and including
// to.
func (st *stream) read(ctx context.Context, to gtid.LSN) error {
	from := next(st.pos)
	if st.partial != nil {
		from = *st.partial
	}
	// The instances are listed after the max LSN was read: one created
	// later only has changes after it.
	all, err := listInstances(ctx, st.db)
	if err != nil {
		return err
	}
	var anchorGone *bool
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var cursors []*cursor
	defer func() {
		for _, c := range cursors {
			c.rows.Close()
		}
	}()
	ins := pick(all, st.src.capture, from)
	ins = slices.DeleteFunc(ins, func(in instance) bool { return st.src.isWatermark(in.schema, in.table) })
	var wm []instance
	for _, in := range all {
		if st.src.isWatermark(in.schema, in.table) {
			wm = append(wm, in)
		}
	}
	ins = append(ins, pick(wm, &Filter{}, from)...)
	st.current = map[string]string{}
	for _, in := range ins {
		st.current[in.schema+"."+in.table] = in.name
		var minB []byte
		if err := st.db.QueryRowContext(ctx, "SELECT sys.fn_cdc_get_min_lsn(@p1)", in.name).Scan(&minB); err != nil {
			return fmt.Errorf("sqlserver: read the min LSN of %s: %w", in.name, err)
		}
		lo, err := gtid.LSNOf(minB)
		if err != nil {
			return fmt.Errorf("%w: min LSN of %s: %v", ErrProtocol, in.name, err)
		}
		if lo.IsZero() || lo.Compare(to) > 0 {
			continue // nothing in range yet
		}
		start := from
		if lo.Compare(from) > 0 {
			// The instance has nothing before lo: either it started after
			// the position (a new table, a definition that changed, or a
			// new cluster whose start the capture job had not passed yet),
			// or the cleanup removed changes not read yet. The cleanup job
			// also removes the transactions of cdc.lsn_time_mapping below
			// its low water mark, so the newest transaction read is gone
			// exactly when the cleanup passed it (design D39).
			if anchorGone == nil {
				gone, err := st.gone(ctx, st.real)
				if err != nil {
					return err
				}
				anchorGone = &gone
			}
			if *anchorGone {
				return fmt.Errorf("%w: %s.%s (capture instance %s) starts at %s, the cluster has read up to %s",
					ErrChangesLost, in.schema, in.table, in.name, lo, st.pos)
			}
			start = lo
		}
		q := "SELECT sys.fn_cdc_map_lsn_to_time(__$start_lsn) AS [__$curntvalv_time], * FROM cdc." +
			quoteName("fn_cdc_get_all_changes_"+in.name) + "(@p1, @p2, N'all update old') ORDER BY __$start_lsn, __$seqval, __$operation"
		rows, err := st.db.QueryContext(rctx, q, start[:], to[:])
		if err != nil {
			return fmt.Errorf("sqlserver: read changes of %s: %w", in.name, err)
		}
		c := &cursor{in: in, rows: rows, mark: -1}
		cursors = append(cursors, c)
		if c.t, err = st.tableOf(in, rows); err != nil {
			return err
		}
		if st.src.isWatermark(in.schema, in.table) {
			c.mark = slices.IndexFunc(c.t.cols, func(col column) bool { return strings.EqualFold(col.name, "mark") })
			if c.mark < 0 {
				return fmt.Errorf("%w: the watermark table's capture instance %s has no column mark", ErrConfig, in.name)
			}
		}
		c.vals = make([]any, prefixColumns+len(c.t.cols))
		if err := c.advance(); err != nil {
			return fmt.Errorf("sqlserver: read changes of %s: %w", in.name, err)
		}
	}
	tz, err := st.offset(ctx)
	if err != nil {
		return err
	}
	tx := &txBuilder{st: st}
	for {
		var cur *cursor
		var row changeRow
		for _, c := range cursors {
			if !c.ok {
				continue
			}
			r, err := c.current()
			if err != nil {
				return err
			}
			if cur == nil || before(r, row) {
				cur, row = c, r
			}
		}
		if cur == nil {
			break
		}
		if err := tx.add(ctx, cur, row, tz); err != nil {
			return err
		}
		if err := cur.advance(); err != nil {
			return fmt.Errorf("sqlserver: read changes of %s: %w", cur.in.name, err)
		}
	}
	if err := tx.finish(ctx); err != nil {
		return err
	}
	if st.partial != nil {
		return fmt.Errorf("%w: %s", ErrPartialLost, st.partial)
	}
	st.pos = to
	return nil
}

// tableOf returns the schema of an instance's captured columns, from the
// result columns of its change function (after the prefix columns).
func (st *stream) tableOf(in instance, rows *sql.Rows) (*table, error) {
	cts, err := rows.ColumnTypes()
	if err != nil {
		return nil, fmt.Errorf("sqlserver: columns of %s: %w", in.name, err)
	}
	var cols []column
	for i, ct := range cts {
		if i == 0 {
			continue
		}
		if strings.HasPrefix(ct.Name(), "__$") {
			if i >= prefixColumns {
				return nil, fmt.Errorf("%w: change function of %s has column %s after the captured ones", ErrProtocol, in.name, ct.Name())
			}
			continue
		}
		if i < prefixColumns {
			return nil, fmt.Errorf("%w: change function of %s has %s where __$ columns belong", ErrProtocol, in.name, ct.Name())
		}
		cols = append(cols, newColumn(ct))
	}
	t := newTable(in.schema, in.table, cols, in.keys)
	if old, ok := st.tables[in.name]; ok && old.schema.GetId() == t.schema.GetId() {
		return old, nil
	}
	st.tables[in.name] = t
	return t, nil
}

// realAt returns the newest transaction at or before l in
// cdc.lsn_time_mapping, leaving out the capture job's scan markers
// (tran_id 0x00); zero if there is none.
func realAt(ctx context.Context, db *sql.DB, l gtid.LSN) (gtid.LSN, error) {
	var b []byte
	if err := db.QueryRowContext(ctx, "SELECT MAX(start_lsn) FROM cdc.lsn_time_mapping WHERE start_lsn <= @p1 AND tran_id <> 0x00", l[:]).Scan(&b); err != nil {
		return gtid.LSN{}, fmt.Errorf("sqlserver: read cdc.lsn_time_mapping: %w", err)
	}
	if b == nil {
		return gtid.LSN{}, nil
	}
	r, err := gtid.LSNOf(b)
	if err != nil {
		return gtid.LSN{}, fmt.Errorf("%w: lsn_time_mapping: %v", ErrProtocol, err)
	}
	return r, nil
}

// gone reports whether the transaction l is no longer in
// cdc.lsn_time_mapping: the cleanup removed it. The zero LSN is never gone.
func (st *stream) gone(ctx context.Context, l gtid.LSN) (bool, error) {
	if l.IsZero() {
		return false, nil
	}
	var t sql.NullTime
	if err := st.db.QueryRowContext(ctx, "SELECT sys.fn_cdc_map_lsn_to_time(@p1)", l[:]).Scan(&t); err != nil {
		return false, fmt.Errorf("sqlserver: read the time of %s: %w", l, err)
	}
	return !t.Valid, nil
}

// offset returns the server's offset from UTC, to turn the commit times of
// cdc.lsn_time_mapping, which are local, into UTC.
func (st *stream) offset(ctx context.Context) (time.Duration, error) {
	var m int64
	if err := st.db.QueryRowContext(ctx, "SELECT DATEPART(tzoffset, SYSDATETIMEOFFSET())").Scan(&m); err != nil {
		return 0, fmt.Errorf("sqlserver: read the time zone: %w", err)
	}
	return time.Duration(m) * time.Minute, nil
}

// txBuilder turns change rows in commit order into batches.
type txBuilder struct {
	st      *stream
	open    bool
	lsn     gtid.LSN
	at      time.Time
	counter uint64
	seq     uint32 // events of the transaction so far, proposed or pending
	skip    uint32 // events already stored (a partial transaction)
	first   uint32 // first_seq of the pending batch
	events  []*pb.Event
	schemas []*pb.Schema
	size    int
	before  *pb.Row // the old row of an update, waiting for its new row
	beforeC *cursor
	beforeS gtid.LSN
	chunk   *chunk // a backfill chunk whose high watermark the transaction holds
	// backfill is the progress of the chunk in the pending events.
	backfill *pb.BackfillChunk
}

func (tx *txBuilder) add(ctx context.Context, c *cursor, r changeRow, tz time.Duration) error {
	st := tx.st
	if !tx.open || r.lsn != tx.lsn {
		if err := tx.finish(ctx); err != nil {
			return err
		}
		tx.open, tx.lsn, tx.seq, tx.first, tx.skip = true, r.lsn, 0, 0, 0
		// The driver gives a datetime's wall clock in UTC; the mapping's
		// times are the server's local time.
		tx.at = time.Time{}
		if !r.at.IsZero() {
			tx.at = r.at.Add(-tz)
		}
		if st.partial != nil {
			if r.lsn != *st.partial {
				return fmt.Errorf("%w: %s (the next transaction there is %s)", ErrPartialLost, st.partial, r.lsn)
			}
			tx.counter, tx.skip, tx.first = st.partialCounter, st.partialSeq, st.partialSeq
		} else {
			st.counter++
			tx.counter = st.counter
		}
	}
	if c.mark >= 0 {
		// A backfill watermark: never an event (design D40).
		if (r.op == 2 || r.op == 4) && st.bf != nil {
			mark, _ := r.cols[c.mark].(string)
			if ch := st.bf.watermark(mark); ch != nil {
				if tx.chunk != nil {
					tx.chunk.outcome <- "two high watermarks in one transaction"
				}
				tx.chunk = ch
			}
		}
		return nil
	}
	row, err := c.t.row(r.cols)
	if err != nil {
		return err
	}
	var ev *pb.Event
	switch r.op {
	case 1:
		ev = &pb.Event{Op: pb.Op_OP_DELETE, Before: row}
	case 2:
		ev = &pb.Event{Op: pb.Op_OP_INSERT, After: row}
	case 3:
		tx.before, tx.beforeC, tx.beforeS = row, c, r.seq
		return nil
	case 4:
		if tx.before == nil || tx.beforeC != c || tx.beforeS != r.seq {
			return fmt.Errorf("%w: new row of an update without its old row in %s", ErrProtocol, c.in.name)
		}
		ev = &pb.Event{Op: pb.Op_OP_UPDATE, Before: tx.before, After: row}
		tx.before = nil
	default:
		return fmt.Errorf("%w: __$operation %d in %s", ErrProtocol, r.op, c.in.name)
	}
	ev.SchemaId = c.t.schema.GetId()
	if st.bf != nil {
		st.bf.observe(c.in.schema+"."+c.in.table, c.t.schema, ev.Before, ev.After)
	}
	tx.seq++
	if tx.seq <= tx.skip {
		return nil // stored before
	}
	n := eventSize(ev)
	if len(tx.events) > 0 && (len(tx.events) >= st.src.cfg.Limits.MaxEvents || tx.size+n > st.src.cfg.Limits.MaxBytes) {
		if err := tx.flush(ctx, false); err != nil {
			return err
		}
	}
	if id := ev.GetSchemaId(); !st.sent[id] && !st.src.state.HasSchema(id) {
		st.sent[id] = true
		tx.schemas = append(tx.schemas, c.t.schema)
	}
	tx.events = append(tx.events, ev)
	tx.size += n
	return nil
}

func unixMicro(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMicro()
}

func eventSize(ev *pb.Event) int {
	n := 16
	for _, r := range []*pb.Row{ev.GetBefore(), ev.GetAfter()} {
		for _, v := range r.GetValues() {
			n += len(v.GetData()) + 2
		}
	}
	return n
}

// flush proposes the pending events of the open transaction.
func (tx *txBuilder) flush(ctx context.Context, final bool) error {
	st := tx.st
	tb := &pb.TxBatch{
		CommitLsn: tx.counter, EndLsn: tx.counter, CommitTimeUs: unixMicro(tx.at), Gtid: tx.lsn.String(),
		FirstSeq: tx.first, Final: final, Events: tx.events, Schemas: tx.schemas, Backfill: tx.backfill,
	}
	tx.backfill = nil
	if err := st.propose(ctx, tb); err != nil {
		return err
	}
	tx.first += uint32(len(tx.events))
	tx.events, tx.schemas, tx.size = nil, nil, 0
	if final {
		st.partial = nil
		st.pos, st.proposed, st.real = tx.lsn, tx.lsn, tx.lsn
	} else {
		l := tx.lsn
		st.partial, st.partialSeq, st.partialCounter = &l, tx.first, tx.counter
	}
	return nil
}

// finish ends the open transaction.
func (tx *txBuilder) finish(ctx context.Context) error {
	if !tx.open {
		return nil
	}
	tx.open = false
	if tx.before != nil {
		return fmt.Errorf("%w: old row of an update without its new row in %s", ErrProtocol, tx.beforeC.in.name)
	}
	if c := tx.chunk; c != nil {
		tx.chunk = nil
		return tx.storeChunk(ctx, c)
	}
	if len(tx.events) == 0 && tx.first == tx.skip && tx.skip > 0 {
		// Everything was stored before but the end: store the end.
		return tx.flush(ctx, true)
	}
	if len(tx.events) == 0 && tx.seq == 0 {
		return nil
	}
	return tx.flush(ctx, true)
}

// storeChunk stores a backfill chunk as the transaction of its high
// watermark, which is the reader's own write and holds nothing else. The
// reader keeps a chunk within the batch limits, so it is never split.
func (tx *txBuilder) storeChunk(ctx context.Context, c *chunk) error {
	st := tx.st
	if tx.seq > 0 || tx.skip > 0 {
		c.outcome <- "high watermark in a transaction with other changes"
		return tx.flush(ctx, true)
	}
	if name, ok := st.current[c.table]; ok && name != c.instance {
		c.outcome <- "the stream reads the table with another definition"
		return nil
	}
	evs := c.events()
	if s := c.schema; len(evs) > 0 && !st.sent[s.GetId()] && !st.src.state.HasSchema(s.GetId()) {
		tx.schemas = append(tx.schemas, s)
		st.sent[s.GetId()] = true
	}
	tx.events = evs
	tx.backfill = &pb.BackfillChunk{Table: c.table, Id: c.id, AfterKey: c.afterKey, LastKey: c.lastKey, Done: c.done}
	if err := tx.flush(ctx, true); err != nil {
		return err
	}
	c.outcome <- ""
	return nil
}
