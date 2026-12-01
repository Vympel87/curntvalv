package mysql

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"

	"github.com/Vympel87/curntvalv/internal/fsm"
	"github.com/Vympel87/curntvalv/internal/gtid"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
	"github.com/Vympel87/curntvalv/internal/raft"
	"github.com/Vympel87/curntvalv/internal/wal"
)

var (
	_ Node  = (*raft.Node)(nil)
	_ State = (*fsm.FSM)(nil)
)

// mysqlURL returns the test server's URL (an account that may create
// databases and read the binlog) or skips the test.
func mysqlURL(t *testing.T) string {
	t.Helper()
	u := os.Getenv("CURNTVALV_TEST_MYSQL_URL")
	if u == "" {
		t.Skip("CURNTVALV_TEST_MYSQL_URL not set; run `make test-mysql` to test against a real MySQL")
	}
	return u
}

var nameSeq atomic.Uint64

// myEnv is one test's database, dropped when the test ends.
type myEnv struct {
	t   *testing.T
	url string // without a database
	db  string
	c   *client.Conn
}

func newMyEnv(t *testing.T) *myEnv {
	t.Helper()
	url := mysqlURL(t)
	c, err := parseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := client.Connect(c.addr, c.user, c.password, "")
	if err != nil {
		t.Fatal(err)
	}
	e := &myEnv{t: t, url: url, c: conn,
		db: fmt.Sprintf("t%d_%d", time.Now().UnixNano()%1_000_000_000, nameSeq.Add(1))}
	e.exec("CREATE DATABASE " + e.db)
	e.exec("CREATE TABLE " + e.db + ".orders (id int PRIMARY KEY, note varchar(100))")
	t.Cleanup(func() {
		conn.Execute("DROP DATABASE IF EXISTS " + e.db)
		conn.Close()
	})
	return e
}

func (e *myEnv) exec(sql string, args ...any) {
	e.t.Helper()
	r, err := e.c.Execute(sql, args...)
	if err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	r.Close()
}

func (e *myEnv) config(limits Limits) Config {
	cfg := Config{URL: e.url, Tables: []string{e.db + ".*"}, StatusInterval: 200 * time.Millisecond, Limits: limits,
		ServerID: uint32(DefaultServerID + nameSeq.Add(1))}
	if os.Getenv("CURNTVALV_TEST_LOG") != "" {
		cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return cfg
}

// testNode is a single-node Raft cluster on disk with the metadata FSM.
type testNode struct {
	t      *testing.T
	dir    string
	node   *raft.Node
	fsm    *fsm.FSM
	log    *wal.Log
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func startNode(t *testing.T, dir string) *testNode {
	t.Helper()
	log, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	snaps, err := raft.NewFileSnapshotStore(filepath.Join(dir, "snaps"), true)
	if err != nil {
		t.Fatal(err)
	}
	f := fsm.New()
	node, err := raft.NewNode(raft.Config{ID: 1, Peers: []uint64{1}, TickInterval: 5 * time.Millisecond, SnapshotEntries: 50},
		raft.Storage{Log: log, Stable: raft.NewFileStableStore(filepath.Join(dir, "state"), true), Snapshots: snaps},
		nopTransport{}, f)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &testNode{t: t, dir: dir, node: node, fsm: f, log: log, cancel: cancel}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		if err := node.Run(ctx); err != nil {
			t.Errorf("raft: %v", err)
		}
	}()
	t.Cleanup(n.stop)
	return n
}

func (n *testNode) stop() {
	if n.cancel == nil {
		return
	}
	n.cancel()
	n.wg.Wait()
	n.log.Close()
	n.cancel = nil
}

type nopTransport struct{}

func (nopTransport) Send(raft.Message) {}

func runSource(t *testing.T, cfg Config, n *testNode) (*Source, func()) {
	t.Helper()
	src, err := New(cfg, n.node, n.fsm)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); src.Run(ctx) }()
	var once sync.Once
	stop := func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	return src, stop
}

type storedEvent struct {
	lsn    uint64
	seq    uint32
	gtid   string
	op     pb.Op
	table  string
	values []string // of the after image, else the before image; NULL as "<null>"
}

// events reads every stored event from the node's log.
func (n *testNode) events() []storedEvent {
	n.t.Helper()
	ctx := context.Background()
	var out []storedEvent
	from := uint64(0)
	for {
		es, err := n.node.ReadCommitted(ctx, from, 500)
		if err != nil {
			n.t.Fatal(err)
		}
		if len(es) == 0 {
			return out
		}
		for _, e := range es {
			from = e.Index + 1
			tb, ok, err := fsm.DecodeTxBatch(e.Data)
			if err != nil {
				n.t.Fatal(err)
			}
			if !ok {
				continue
			}
			for i, ev := range tb.GetEvents() {
				se := storedEvent{lsn: tb.GetCommitLsn(), seq: tb.GetFirstSeq() + uint32(i), gtid: tb.GetGtid(), op: ev.GetOp()}
				if sc, ok := n.fsm.Schema(ev.GetSchemaId()); ok {
					se.table = sc.GetName()
				}
				r := ev.GetAfter()
				if r == nil {
					r = ev.GetBefore()
				}
				for _, v := range r.GetValues() {
					if v.GetKind() == pb.ValueKind_VALUE_KIND_NULL {
						se.values = append(se.values, "<null>")
					} else {
						se.values = append(se.values, string(v.GetData()))
					}
				}
				out = append(out, se)
			}
		}
	}
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitStarted waits until the cluster stored its start position: changes
// after it are captured.
func waitStarted(t *testing.T, n *testNode) {
	t.Helper()
	waitFor(t, "start position", 10*time.Second, func() bool { return n.fsm.Source().MySQL })
}

func TestIngestChanges(t *testing.T) {
	e := newMyEnv(t)
	n := startNode(t, t.TempDir())
	runSource(t, e.config(Limits{}), n)
	waitStarted(t, n)

	e.exec("INSERT INTO " + e.db + ".orders VALUES (1, 'a'), (2, 'b')")
	e.exec("UPDATE " + e.db + ".orders SET note = 'c' WHERE id = 1")
	e.exec("DELETE FROM " + e.db + ".orders WHERE id = 2")
	e.exec("CREATE TABLE " + e.db + ".other (id int PRIMARY KEY)") // DDL: no event
	e.exec("TRUNCATE TABLE " + e.db + ".orders")

	waitFor(t, "5 events", 10*time.Second, func() bool { return len(n.events()) == 5 })
	evs := n.events()
	want := []struct {
		op     pb.Op
		values string
	}{{pb.Op_OP_INSERT, "1 a"}, {pb.Op_OP_INSERT, "2 b"}, {pb.Op_OP_UPDATE, "1 c"}, {pb.Op_OP_DELETE, "2 b"}, {pb.Op_OP_TRUNCATE, ""}}
	for i, w := range want {
		g := evs[i]
		if g.op != w.op || strings.Join(g.values, " ") != w.values || g.table != "orders" || g.gtid == "" {
			t.Fatalf("event %d: got %+v, want %+v", i, g, w)
		}
	}
	// Each statement was its own transaction: seq restarts, numbers grow.
	if evs[0].seq != 0 || evs[1].seq != 1 || evs[2].seq != 0 || !(evs[0].lsn < evs[2].lsn && evs[2].lsn < evs[3].lsn) {
		t.Fatalf("keys: %+v", evs)
	}
	src := n.fsm.Source()
	set := gtid.MustParsePos(src.GTIDSet)
	for _, ev := range evs {
		if !set.Contains(ev.gtid) {
			t.Fatalf("stored set %s lacks %s", src.GTIDSet, ev.gtid)
		}
	}
	// The CREATE TABLE is stored as a position within StatusInterval.
	waitFor(t, "position past the DDL", 5*time.Second, func() bool {
		srv := e.serverExecuted()
		return n.fsm.Source().GTIDSet == srv.String()
	})
	if a := n.fsm.Source().Anomalies; a != 0 {
		t.Fatalf("%d anomalies", a)
	}
	sc, ok := n.fsm.TableSchema(e.db, "orders")
	if !ok || len(sc.GetColumns()) != 2 || !sc.GetColumns()[0].GetKey() || sc.GetColumns()[1].GetSourceType() != "varchar" ||
		sc.GetColumns()[1].GetTypeOid() != oidText || sc.GetReplicaIdentity() != replicaIdentityFull {
		t.Fatalf("schema %v", sc)
	}
}

// serverExecuted is the server's position: MySQL's gtid_executed or
// MariaDB's gtid_binlog_pos.
func (e *myEnv) serverExecuted() gtid.Pos {
	e.t.Helper()
	q := "SELECT @@GLOBAL.gtid_executed"
	if e.mariaDB() {
		q = "SELECT @@GLOBAL.gtid_binlog_pos"
	}
	r, err := e.c.Execute(q)
	if err != nil {
		e.t.Fatal(err)
	}
	defer r.Close()
	s, _ := r.GetString(0, 0)
	return gtid.MustParsePos(s)
}

// mariaDB reports whether the test server is MariaDB.
func (e *myEnv) mariaDB() bool {
	e.t.Helper()
	r, err := e.c.Execute("SELECT @@version")
	if err != nil {
		e.t.Fatal(err)
	}
	v, _ := r.GetString(0, 0)
	return strings.Contains(strings.ToLower(v), "mariadb")
}

// recursionLimit lets recursive queries generate many rows (MySQL).
func (e *myEnv) recursionLimit() {
	e.t.Helper()
	if e.mariaDB() {
		e.exec("SET SESSION max_recursive_iterations = 1000000")
	} else {
		e.exec("SET SESSION cte_max_recursion_depth = 1000000")
	}
}

func TestColumnTypes(t *testing.T) {
	e := newMyEnv(t)
	n := startNode(t, t.TempDir())
	runSource(t, e.config(Limits{}), n)
	waitStarted(t, n)
	e.exec(`CREATE TABLE ` + e.db + `.types (
		id bigint unsigned PRIMARY KEY, ti tinyint, tu tinyint unsigned, si smallint, su smallint unsigned,
		mi mediumint, i int, iu int unsigned, b bigint, d decimal(10,3), f float, dbl double,
		bt bit(10), y year, dt date, tm time(3), dtm datetime(6), ts timestamp(2) NULL,
		c char(3), vc varchar(20), tx text, bn binary(2), vb varbinary(4), bl blob,
		e enum('red','green'), st set('a','b','c'), j json, l1 varchar(10) CHARACTER SET latin1, n int)`)
	e.exec(`SET time_zone = '+07:00'`)
	e.exec(`INSERT INTO ` + e.db + `.types VALUES (18446744073709551615, -128, 255, -32768, 65535, -8388608,
		-2147483648, 4294967295, -9223372036854775808, -1234567.125, 1.5, 0.1, b'1000000001', 2024, '2024-02-29',
		'-12:34:56.789', '2024-02-29 23:59:59.123456', '2024-02-29 07:00:00.25', 'ab', 'héllo', 'text',
		x'0102', x'ff', x'00ff', 'green', 'a,c', '{"k": [1, 2.5, "x"]}', 'café', NULL)`)
	e.exec(`INSERT INTO ` + e.db + `.types (id, dt, dtm) VALUES (1, '2024-01-01', '2024-01-01 00:00:00')`)
	waitFor(t, "2 rows", 10*time.Second, func() bool { return len(n.events()) == 2 })
	got := n.events()[0].values
	want := []string{"18446744073709551615", "-128", "255", "-32768", "65535", "-8388608",
		"-2147483648", "4294967295", "-9223372036854775808", "-1234567.125", "1.5", "0.1", "1000000001", "2024", "2024-02-29",
		"-12:34:56.789", "2024-02-29 23:59:59.123456", "2024-02-29 00:00:00.25+00", "ab", "héllo", "text",
		`\x0102`, `\xff`, `\x00ff`, "green", "a,c", `{"k":[1,2.5,"x"]}`, "café", "<null>"}
	if e.mariaDB() {
		want[26] = `{"k": [1, 2.5, "x"]}` // JSON is text in MariaDB: as written
	}
	if len(got) != len(want) {
		t.Fatalf("%d values: %q", len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("column %d: got %q, want %q", i, got[i], want[i])
		}
	}
	sc, _ := n.fsm.TableSchema(e.db, "types")
	types := map[string]uint32{"id": oidNumeric, "tu": oidInt2, "su": oidInt4, "iu": oidInt8, "d": oidNumeric,
		"bt": oidVarbit, "tm": oidInterval, "dtm": oidTimestamp, "ts": oidTimestampTZ, "bn": oidBytea, "bl": oidBytea,
		"tx": oidText, "j": oidJSONB, "e": oidText}
	if e.mariaDB() {
		types["j"] = oidText
	}
	for _, c := range sc.GetColumns() {
		if w, ok := types[c.GetName()]; ok && c.GetTypeOid() != w {
			t.Errorf("column %s: oid %d (%s), want %d", c.GetName(), c.GetTypeOid(), c.GetSourceType(), w)
		}
		if c.GetName() == "d" && (c.GetTypeModifier() != numericMod(10, 3) || c.GetSourceType() != "decimal(10,3)") {
			t.Errorf("decimal column %v", c)
		}
		if c.GetName() == "dtm" && c.GetSourceType() != "datetime(6)" {
			t.Errorf("datetime column %v", c)
		}
	}
}

func TestLargeTransactionIsSplitInLog(t *testing.T) {
	e := newMyEnv(t)
	n := startNode(t, t.TempDir())
	src, _ := runSource(t, e.config(Limits{MaxEvents: 100}), n)
	waitStarted(t, n)
	e.exec("INSERT INTO " + e.db + ".orders WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 250) SELECT n, 'x' FROM g")
	waitFor(t, "250 events", 10*time.Second, func() bool { return len(n.events()) == 250 })
	for i, ev := range n.events() {
		if ev.seq != uint32(i) || ev.values[0] != fmt.Sprint(i+1) {
			t.Fatalf("event %d: %+v", i, ev)
		}
	}
	if s := n.fsm.Source(); s.PartialLSN != 0 || s.Anomalies != 0 {
		t.Fatalf("source %+v", s)
	}
	if st := src.Stats(); st.Events != 250 || st.Transactions != 1 || st.Batches < 3 {
		t.Fatalf("stats %+v", st)
	}
}

// The source and the node are stopped and restarted from disk many times
// while a writer runs; every row must be stored exactly once, in order.
func TestRestartsStoreEveryRowOnce(t *testing.T) {
	e := newMyEnv(t)
	dir := t.TempDir()
	n := startNode(t, dir)
	cfg := e.config(Limits{MaxEvents: 3})
	_, stop := runSource(t, cfg, n)
	waitStarted(t, n)

	const rows = 600
	writerDone := make(chan error, 1)
	go func() {
		c, err := parseURL(e.url)
		if err != nil {
			writerDone <- err
			return
		}
		w, err := client.Connect(c.addr, c.user, c.password, e.db)
		if err != nil {
			writerDone <- err
			return
		}
		defer w.Close()
		for i := 1; i <= rows; i += 20 {
			// 20 rows per transaction, so many batches get split; and a
			// transaction on another database in between, without
			// captured changes.
			q := fmt.Sprintf("INSERT INTO orders WITH RECURSIVE g(n) AS (SELECT %d UNION ALL SELECT n + 1 FROM g WHERE n < %d) SELECT n, 'r' FROM g", i, i+19)
			if _, err := w.Execute(q); err != nil {
				writerDone <- err
				return
			}
			if _, err := w.Execute("DO 1"); err != nil {
				writerDone <- err
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		writerDone <- nil
	}()

	for range 6 {
		time.Sleep(150 * time.Millisecond)
		stop()
		n.stop()
		n = startNode(t, dir)
		_, stop = runSource(t, cfg, n)
	}
	if err := <-writerDone; err != nil {
		t.Fatal(err)
	}
	waitFor(t, "all rows", 20*time.Second, func() bool { return len(n.events()) >= rows })
	evs := n.events()
	if len(evs) != rows {
		t.Fatalf("%d events, want %d", len(evs), rows)
	}
	for i, ev := range evs {
		if ev.values[0] != fmt.Sprint(i+1) {
			t.Fatalf("event %d is row %s", i, ev.values[0])
		}
	}
	if a := n.fsm.Source().Anomalies; a != 0 {
		t.Fatalf("%d anomalies", a)
	}
}

func TestCheckRejectsBadSetup(t *testing.T) {
	e := newMyEnv(t)
	if err := Check(context.Background(), e.url); err != nil {
		t.Fatalf("Check: %v", err)
	}
	e.exec("SET GLOBAL binlog_row_metadata = MINIMAL")
	defer e.exec("SET GLOBAL binlog_row_metadata = FULL")
	err := Check(context.Background(), e.url)
	if !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "binlog_row_metadata") {
		t.Fatalf("Check with minimal metadata: %v", err)
	}
}

// A position whose transactions the server purged, or one with
// transactions the server lacks, stops ingest.
func TestSessionChecksPosition(t *testing.T) {
	e := newMyEnv(t)
	n := startNode(t, t.TempDir())
	// A position from another server.
	other := "5ab5e5f0-71ca-11e1-9e33-c80aa9429562:1-3"
	if e.mariaDB() {
		other = "9-1-3" // a domain the server does not have
	}
	data, err := fsm.EncodeTxBatch(&pb.TxBatch{CommitLsn: 1, EndLsn: 1, GtidSet: &other, Final: true})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "leader", 5*time.Second, func() bool {
		st, err := n.node.Status(context.Background())
		return err == nil && st.State == raft.StateLeader
	})
	p, err := n.node.ProposeAsync(context.Background(), 0, data)
	if err == nil {
		_, err = p.Wait(context.Background())
	}
	if err != nil {
		t.Fatal(err)
	}
	src, _ := runSource(t, e.config(Limits{}), n)
	waitFor(t, "failed source", 10*time.Second, func() bool { h, _ := src.Health(); return h == "failed" })
	if _, msg := src.Health(); !strings.Contains(msg, ErrDiverged.Error()) {
		t.Fatalf("error %q", msg)
	}

	// A source reset (design D37) forgets what the server lacks and goes on.
	idx, r, err := src.Reset(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if idx == 0 || r.GetPreviousGtidSet() != other || r.GetGtidSet() != "" || !strings.Contains(r.GetReason(), "lacks") {
		t.Fatalf("reset %v", r)
	}
	if _, _, err := src.Reset(context.Background()); !errors.Is(err, ErrNotFailed) {
		t.Fatalf("second reset: %v", err)
	}
	// The new position is empty: the server's transactions are read from
	// its first binlog; this test's own row arrives.
	waitFor(t, "running", 10*time.Second, func() bool { h, _ := src.Health(); return h == "running" })
	e.exec("INSERT INTO " + e.db + ".orders VALUES (7, 'after reset')")
	waitFor(t, "row after the reset", 30*time.Second, func() bool {
		for _, ev := range n.events() {
			if ev.table == "orders" && len(ev.values) == 2 && ev.values[1] == "after reset" {
				return true
			}
		}
		return false
	})
	var resets int
	for _, le := range n.loggedAll() {
		if le.GetOp() == pb.Op_OP_SOURCE_RESET {
			resets++
		}
	}
	if pos := n.fsm.Source(); resets != 1 || pos.Anomalies != 0 || !pos.MySQL {
		t.Fatalf("%d resets, position %+v", resets, pos)
	}
}

func TestResetNeedsAFailedSource(t *testing.T) {
	e := newMyEnv(t)
	n := startNode(t, t.TempDir())
	src, _ := runSource(t, e.config(Limits{}), n)
	waitStarted(t, n)
	if _, _, err := src.Reset(context.Background()); !errors.Is(err, ErrNotFailed) {
		t.Fatalf("reset of a running source: %v", err)
	}
}
