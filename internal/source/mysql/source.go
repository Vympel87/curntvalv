package mysql

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gm "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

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
	TableSchema(namespace, name string) (*pb.Schema, bool)
	Backfills() []*pb.Backfill
}

// DefaultServerID is the replica server_id the source uses unless told
// otherwise; it must differ from the server_id of every real replica.
// Unlike a Postgres slot, a binlog may have several readers, so no fencing
// is needed (design D35): a previous leader that still reads can no longer
// commit anything, and its session ends once it sees it is not the leader.
const DefaultServerID = 1_384_000

// Config configures the MySQL source.
type Config struct {
	// URL is mysql://user:password@host:port/database?tls=MODE.
	URL string
	// Tables are the captured tables, "db.table" patterns (Filter); empty
	// means every table of the URL's database.
	Tables   []string
	ServerID uint32 // default DefaultServerID
	// StatusInterval is how often transactions without captured changes
	// are stored as a position. Default 10s.
	StatusInterval time.Duration
	Limits         Limits
	// WatermarkTable is the "db.table" backfills write their watermarks to
	// (design D36), created if missing; default DefaultWatermarkTable in
	// the URL's database.
	WatermarkTable string
	// BackfillInitial starts a backfill of every captured table with a
	// primary key when the cluster starts from nothing.
	BackfillInitial bool
	Logger          *slog.Logger
}

var (
	// ErrBinlogLost means the server no longer has binlogs with
	// transactions the cluster has not read (design D35).
	ErrBinlogLost = errors.New("mysql: the server purged binlogs with transactions not stored yet; refusing to continue (changes are lost)")
	// ErrDiverged means the cluster stored transactions this server does
	// not have: another server, or a replica that is behind.
	ErrDiverged = errors.New("mysql: the stored position has transactions this server does not have; refusing to continue")
	// ErrPostgresPosition means the cluster stores a Postgres position.
	ErrPostgresPosition = errors.New("mysql: the cluster holds changes of a Postgres source; one cluster reads one source")
	// ErrNotFailed is returned by Reset when ingest has not stopped because
	// of its position.
	ErrNotFailed = errors.New("mysql: ingest has not stopped because of its position on this node; a source reset is only for that")
)

// Source runs the MySQL ingest on whichever node is the Raft leader.
type Source struct {
	cfg       Config
	conn      conn
	capture   *Filter
	watermark string // "db.table", "" without a database to put it in
	node      Node
	state     State
	log       *slog.Logger

	mu         sync.Mutex
	health     string // standby, running, retrying, failed
	lastErr    string
	stats      Stats
	failedTerm uint64
	failErr    error // what stopped ingest in failedTerm
}

// Stats count what this node proposed to the log since it started.
type Stats struct {
	Batches      uint64 // log entries proposed, including position-only ones
	Transactions uint64 // transactions with changes, counted at their last batch
	Events       uint64 // row changes
}

// New returns a source. It does no I/O.
func New(cfg Config, node Node, state State) (*Source, error) {
	c, err := parseURL(cfg.URL)
	if err != nil {
		return nil, err
	}
	tables := cfg.Tables
	if len(tables) == 0 {
		if c.db == "" {
			return nil, fmt.Errorf("%w: no tables to capture: give a database in the URL or table patterns", ErrConfig)
		}
		tables = []string{c.db + ".*"}
	}
	capture, err := NewFilter(tables)
	if err != nil {
		return nil, err
	}
	if cfg.ServerID == 0 {
		cfg.ServerID = DefaultServerID
	}
	if cfg.StatusInterval <= 0 {
		cfg.StatusInterval = 10 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	wm := cfg.WatermarkTable
	if wm == "" && c.db != "" {
		wm = c.db + "." + DefaultWatermarkTable
	}
	if wm != "" && !strings.Contains(wm, ".") {
		return nil, fmt.Errorf("%w: watermark table %q: give it as DB.TABLE", ErrConfig, wm)
	}
	return &Source{cfg: cfg, conn: c, capture: capture, watermark: wm, node: node, state: state,
		log: cfg.Logger.With("component", "mysql-source"), health: "standby"}, nil
}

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
	return errors.Is(err, ErrConfig) || errors.Is(err, ErrBinlogLost) || errors.Is(err, ErrDiverged) ||
		errors.Is(err, ErrPartialLost) || errors.Is(err, ErrProtocol) || errors.Is(err, ErrPostgresPosition)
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
				s.log.Error("ingest stopped; to accept the gap and continue with what the server has, run `curntvalv source reset --to-server` (design D37)", "err", err)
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

var errNotLeader = errors.New("mysql: no longer the leader")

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

// server is what a session learned about the MySQL server.
type server struct {
	uuid     string
	version  string
	executed gtid.Set
	purged   gtid.Set
}

// connect opens a normal connection.
func (s *Source) connect(ctx context.Context) (*client.Conn, error) {
	var opts []client.Option
	if s.conn.tls != nil {
		opts = append(opts, func(c *client.Conn) error { c.SetTLSConfig(s.conn.tls); return nil })
	}
	c, err := client.ConnectWithContext(ctx, s.conn.addr, s.conn.user, s.conn.password, "", 10*time.Second, opts...)
	if err != nil {
		return nil, fmt.Errorf("mysql: connect to %s: %w", s.conn.addr, err)
	}
	return c, nil
}

// Check connects to MySQL and checks that it is set up for curntValv. A
// setup problem matches ErrConfig and says how to fix it.
func Check(ctx context.Context, rawURL string) error {
	s, err := New(Config{URL: rawURL, Tables: []string{"*.*"}}, nil, nil)
	if err != nil {
		return err
	}
	c, err := s.connect(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	_, err = inspect(c)
	return err
}

// inspect checks the binlog settings and reads the server's GTID state.
func inspect(c *client.Conn) (server, error) {
	r, err := c.Execute(`SELECT @@log_bin, @@binlog_format, @@binlog_row_image, @@binlog_row_metadata,
		@@gtid_mode, @@server_uuid, @@version, @@GLOBAL.gtid_executed, @@GLOBAL.gtid_purged, @@binlog_row_value_options`)
	if err != nil {
		return server{}, fmt.Errorf("mysql: read settings (MySQL 8.0 or later is needed): %w", err)
	}
	defer r.Close()
	str := func(i int) string { v, _ := r.GetString(0, i); return v }
	logBin, _ := r.GetInt(0, 0)
	want := []struct{ name, got, want, fix string }{
		{"log_bin", fmt.Sprint(logBin), "1", "start mysqld with --log-bin"},
		{"binlog_format", str(1), "ROW", "SET PERSIST binlog_format = ROW"},
		{"binlog_row_image", str(2), "FULL", "SET PERSIST binlog_row_image = FULL"},
		{"binlog_row_metadata", str(3), "FULL", "SET PERSIST binlog_row_metadata = FULL"},
		{"gtid_mode", str(4), "ON", "enforce_gtid_consistency = ON and gtid_mode = ON, see the MySQL manual"},
		{"binlog_row_value_options", str(9), "", "SET PERSIST binlog_row_value_options = ''"},
	}
	for _, w := range want {
		if !strings.EqualFold(w.got, w.want) {
			return server{}, fmt.Errorf("%w: %s is %q, need %q (%s)", ErrConfig, w.name, w.got, w.want, w.fix)
		}
	}
	srv := server{uuid: str(5), version: str(6)}
	if strings.Contains(strings.ToLower(srv.version), "mariadb") {
		return server{}, fmt.Errorf("%w: MariaDB is not supported yet", ErrConfig)
	}
	if srv.executed, err = gtid.Parse(str(7)); err != nil {
		return server{}, fmt.Errorf("%w: gtid_executed: %v", ErrProtocol, err)
	}
	if srv.purged, err = gtid.Parse(str(8)); err != nil {
		return server{}, fmt.Errorf("%w: gtid_purged: %v", ErrProtocol, err)
	}
	return srv, nil
}

// checkPosition compares the stored position with the server (design
// D35): every stored transaction must be on the server, and every
// transaction the server purged must be stored.
func checkPosition(pos fsm.SourceState, srv server) error {
	stored, err := gtid.Parse(pos.GTIDSet)
	if err != nil {
		return fmt.Errorf("%w: stored position: %v", ErrProtocol, err)
	}
	if missing := stored.Subtract(srv.executed); !missing.Empty() {
		return fmt.Errorf("%w: server %s lacks %s", ErrDiverged, srv.uuid, missing)
	}
	lost := srv.purged.Subtract(stored)
	if pos.PartialGTID != "" {
		if g, err := gtid.ParseGTID(pos.PartialGTID); err == nil {
			var p gtid.Set
			p.Add(g)
			lost.AddSet(srv.purged.Subtract(srv.purged.Subtract(p)))
		}
	}
	if !lost.Empty() {
		return fmt.Errorf("%w: purged but not stored: %s", ErrBinlogLost, lost)
	}
	return nil
}

// session connects to MySQL and streams changes into the log, as leader of
// term, until an error happens or ctx is cancelled.
func (s *Source) session(ctx context.Context, term uint64) error {
	// Make sure the state machine reflects everything committed so far, and
	// that we are still the leader, before reading the source position.
	if _, err := s.node.ReadIndex(ctx); err != nil {
		return err
	}
	pos := s.state.Source()
	if !pos.MySQL && (pos.CommitLSN != 0 || pos.PartialLSN != 0 || pos.SystemID != 0) {
		return ErrPostgresPosition
	}
	c, err := s.connect(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	srv, err := inspect(c)
	if err != nil {
		return err
	}
	if pos.MySQL {
		if err := checkPosition(pos, srv); err != nil {
			return err
		}
	}
	lookup := func(db, name string) *pb.Schema {
		sc, _ := s.state.TableSchema(db, name)
		return sc
	}
	dec, err := newDecoder(s.state, s.cfg.Limits, s.capture, lookup, pos)
	if err != nil {
		return err
	}
	dec.wm = s.watermark
	st := &stream{src: s, term: term}
	defer st.drain(ctx)
	if !pos.MySQL {
		// A new cluster starts after what the server has now. The start is
		// stored before anything is read, so a later session never starts
		// at a newer "now" and skips what this one read.
		if err := st.propose(ctx, dec.startAt(srv.executed)); err != nil {
			return err
		}
		if err := st.settle(ctx, true); err != nil {
			return err
		}
		s.log.Info("new cluster: capturing changes after the server's current position", "gtid_executed", srv.executed)
		if err := s.queueInitial(ctx, c, term); err != nil {
			return err
		}
	}
	// Backfills run beside the stream for as long as it lasts.
	dec.bf = &window{}
	bctx, cancel := context.WithCancel(ctx)
	bdone := make(chan struct{})
	go func() { defer close(bdone); s.runBackfills(bctx, dec.bf, term) }()
	defer func() { cancel(); <-bdone }()
	start, err := gm.ParseMysqlGTIDSet(dec.seen.String())
	if err != nil {
		return fmt.Errorf("%w: %v", ErrProtocol, err)
	}
	cfg := replication.BinlogSyncerConfig{
		ServerID:                s.cfg.ServerID,
		Flavor:                  gm.MySQLFlavor,
		Host:                    s.conn.host,
		Port:                    s.conn.port,
		User:                    s.conn.user,
		Password:                s.conn.password,
		TLSConfig:               s.conn.tls,
		TimestampStringLocation: time.UTC,
		// JSON as MySQL prints it, as a backfill reads it.
		RenderJSONAsMySQLText: true,
		HeartbeatPeriod:       time.Second,
		ReadTimeout:           30 * time.Second,
		DisableRetrySync:      true,
		// The library logs every connect and rotation at info; keep its
		// warnings and errors only.
		Logger: slog.New(warnOnly{s.log.With("component", "mysql-binlog").Handler()}),
	}
	syncer := replication.NewBinlogSyncer(cfg)
	defer syncer.Close()
	streamer, err := syncer.StartSyncGTID(start)
	if err != nil {
		return fmt.Errorf("mysql: start binlog stream: %w", err)
	}
	s.setHealth("running", nil)
	s.log.Info("ingest started", "server_uuid", srv.uuid, "version", srv.version, "tables", s.capture.String(),
		"from", dec.seen.String(), "partial_gtid", pos.PartialGTID)
	return st.run(ctx, streamer, dec)
}

// Limits of the proposals a session keeps in flight (design D11).
const (
	maxInFlight      = 128
	maxInFlightBytes = 8 << 20
)

type inFlight struct {
	p    *raft.Proposal
	size int
}

// stream proposes batches of one session. All proposals are for one term,
// so they form one contiguous run in the log: when one is committed, so are
// all before it. Any failed proposal ends the session; the next one starts
// from the stored position (design D3).
type stream struct {
	src    *Source
	term   uint64
	queue  []inFlight
	queued int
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
	if tb == nil {
		return nil
	}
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

// run reads the binlog and stores batches until an error.
func (st *stream) run(ctx context.Context, streamer *replication.BinlogStreamer, dec *decoder) error {
	interval := st.src.cfg.StatusInterval
	nextPosition := time.Now().Add(interval)
	for {
		if err := st.settle(ctx, false); err != nil {
			return err
		}
		if time.Now().After(nextPosition) {
			if err := st.propose(ctx, dec.takePosition()); err != nil {
				return err
			}
			nextPosition = time.Now().Add(interval)
		}
		// While proposals are in flight, look at them again soon.
		deadline := nextPosition
		if soon := time.Now().Add(20 * time.Millisecond); len(st.queue) > 0 && soon.Before(deadline) {
			deadline = soon
		}
		rctx, cancel := context.WithDeadline(ctx, deadline)
		ev, err := streamer.GetEvent(rctx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			return fmt.Errorf("mysql: binlog: %w", err)
		}
		batches, err := dec.handle(ev)
		if err != nil {
			return err
		}
		for _, b := range batches {
			if err := st.propose(ctx, b); err != nil {
				return err
			}
		}
	}
}

// resettable reports the errors a source reset is for: the stored
// position does not fit the server.
func resettable(err error) bool {
	return errors.Is(err, ErrBinlogLost) || errors.Is(err, ErrDiverged) || errors.Is(err, ErrPartialLost)
}

// resetSet is the position a reset continues after (design D37): the
// stored transactions the server has, plus those it purged. Ingest then
// reads every transaction the server still has and the cluster has not
// stored: only what is gone is skipped, and stored transactions the server
// lacks are forgotten (they would come again if it got them later).
func resetSet(stored gtid.Set, srv server) gtid.Set {
	next := stored.Subtract(stored.Subtract(srv.executed))
	next.AddSet(srv.purged)
	return next
}

// Reset moves the source to a position the server it connects to now can
// continue from (resetSet) and stores an OP_SOURCE_RESET event with the
// old and the new GTID set. It is for a source stopped by its position
// (ErrBinlogLost, ErrDiverged, ErrPartialLost) and works only on the leader
// whose source failed in the current term. Changes between the two
// positions may be missing or repeated; the event tells sinks and
// subscribers so. Ingest starts again afterwards.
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
	s.log.Warn("source reset: ingest continues with what the server has", "previous", r.GetPreviousGtidSet(),
		"gtid_set", r.GetGtidSet(), "index", idx)
	return idx, r, nil
}

func (s *Source) reset(ctx context.Context, term uint64, reason string) (uint64, *pb.SourceReset, error) {
	if _, err := s.node.ReadIndex(ctx); err != nil {
		return 0, nil, err
	}
	pos := s.state.Source()
	if !pos.MySQL {
		return 0, nil, ErrNotFailed
	}
	stored, err := gtid.Parse(pos.GTIDSet)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: stored position: %v", ErrProtocol, err)
	}
	c, err := s.connect(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer c.Close()
	srv, err := inspect(c)
	if err != nil {
		return 0, nil, err
	}
	set := resetSet(stored, srv).String()
	n := max(pos.CommitLSN, pos.PartialLSN) + 1
	r := &pb.SourceReset{PreviousLsn: pos.CommitLSN, Lsn: n, Reason: reason, PreviousGtidSet: pos.GTIDSet, GtidSet: set}
	tb := &pb.TxBatch{CommitLsn: n, EndLsn: n, Final: true, CommitTimeUs: time.Now().UnixMicro(), GtidSet: &set,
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

// warnOnly passes on records of level warn and above.
type warnOnly struct{ slog.Handler }

func (h warnOnly) Enabled(ctx context.Context, l slog.Level) bool {
	return l >= slog.LevelWarn && h.Handler.Enabled(ctx, l)
}

func (h warnOnly) WithAttrs(as []slog.Attr) slog.Handler { return warnOnly{h.Handler.WithAttrs(as)} }

func (h warnOnly) WithGroup(name string) slog.Handler { return warnOnly{h.Handler.WithGroup(name)} }
