package mssql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mssqldb "github.com/microsoft/go-mssqldb"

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

// mssqlURL returns the test server's URL (a login that may create
// databases, sysadmin for CDC) or skips the test.
func mssqlURL(t *testing.T) string {
	t.Helper()
	u := os.Getenv("CURNTVALV_TEST_MSSQL_URL")
	if u == "" {
		t.Skip("CURNTVALV_TEST_MSSQL_URL not set; run `make test-mssql` to test against a real SQL Server")
	}
	return u
}

var nameSeq atomic.Uint64

// captureWait bounds waits on SQL Server Agent's capture job, which falls
// behind on a busy machine (and runs emulated on arm64 Docker).
const captureWait = 90 * time.Second

// msEnv is one test's database with CDC enabled, dropped when the test
// ends.
type msEnv struct {
	t     *testing.T
	admin *sql.DB // on master
	db    *sql.DB // on the test database
	name  string
	url   string // of the test database
}

func openDB(t *testing.T, raw string) *sql.DB {
	t.Helper()
	c, err := mssqldb.NewConnector(raw)
	if err != nil {
		t.Fatal(err)
	}
	return sql.OpenDB(c)
}

func withDatabase(raw, db string) string {
	u, _ := url.Parse(raw)
	q := u.Query()
	q.Set("database", db)
	u.RawQuery = q.Encode()
	return u.String()
}

func newMsEnv(t *testing.T) *msEnv {
	t.Helper()
	raw := mssqlURL(t)
	e := &msEnv{t: t, admin: openDB(t, withDatabase(raw, "master")),
		name: fmt.Sprintf("t%d_%d", time.Now().UnixNano()%1_000_000_000, nameSeq.Add(1))}
	e.url = withDatabase(raw, e.name)
	if _, err := e.admin.Exec("CREATE DATABASE " + e.name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		e.db.Close()
		e.admin.Exec("ALTER DATABASE " + e.name + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
		e.admin.Exec("DROP DATABASE " + e.name)
		e.admin.Close()
	})
	e.db = openDB(t, e.url)
	e.exec("EXEC sys.sp_cdc_enable_db")
	// The capture job scans the log every second, not every five.
	e.exec("EXEC sys.sp_cdc_add_job @job_type = N'capture', @pollinginterval = 1")
	e.exec("CREATE TABLE dbo.orders (id int PRIMARY KEY, note nvarchar(100))")
	e.enable("dbo", "orders", "")
	return e
}

func (e *msEnv) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.db.Exec(q, args...); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
}

// enable creates a capture instance for a table ("" names it schema_table).
func (e *msEnv) enable(schema, table, instance string) {
	e.t.Helper()
	q := "EXEC sys.sp_cdc_enable_table @source_schema = @p1, @source_name = @p2, @role_name = NULL"
	args := []any{schema, table}
	if instance != "" {
		q += ", @capture_instance = @p3"
		args = append(args, instance)
	}
	e.exec(q, args...)
}

// maxLSN is the change tables' current end.
func (e *msEnv) maxLSN() gtid.LSN {
	e.t.Helper()
	var b []byte
	if err := e.db.QueryRow("SELECT sys.fn_cdc_get_max_lsn()").Scan(&b); err != nil {
		e.t.Fatal(err)
	}
	l, _ := gtid.LSNOf(b)
	return l
}

func (e *msEnv) config(limits Limits) Config {
	cfg := Config{URL: e.url, PollInterval: 50 * time.Millisecond, StatusInterval: 200 * time.Millisecond, Limits: limits}
	if os.Getenv("CURNTVALV_TEST_LOG") != "" {
		cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return cfg
}

// testNode is a single-node Raft cluster on disk with the metadata FSM.
type testNode struct {
	t      *testing.T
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
	n := &testNode{t: t, node: node, fsm: f, log: log, cancel: cancel}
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

func runSource(t *testing.T, cfg Config, n *testNode, setup ...func(*Source)) (*Source, func()) {
	t.Helper()
	src, err := New(cfg, n.node, n.fsm)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range setup {
		f(src)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); src.Run(ctx) }()
	var once sync.Once
	stop := func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	t.Cleanup(func() {
		// Runs before stop: what the source was doing when the test failed.
		if t.Failed() {
			state, msg := src.Health()
			t.Logf("source %s %q; stored %+v; %d events", state, msg, n.fsm.Source(), len(n.events()))
		}
	})
	return src, stop
}

type storedEvent struct {
	lsn    uint64
	seq    uint32
	gtid   string
	at     int64
	final  bool
	op     pb.Op
	table  string
	schema string // id
	before []string
	values []string // of the after image, else the before image; NULL as "<null>"
}

func rowStrings(r *pb.Row) []string {
	var out []string
	for _, v := range r.GetValues() {
		if v.GetKind() == pb.ValueKind_VALUE_KIND_NULL {
			out = append(out, "<null>")
		} else {
			out = append(out, string(v.GetData()))
		}
	}
	return out
}

// rows returns the stored row changes, without source reset events.
func (n *testNode) rows() []storedEvent {
	var out []storedEvent
	for _, ev := range n.events() {
		if ev.op != pb.Op_OP_SOURCE_RESET {
			out = append(out, ev)
		}
	}
	return out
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
				se := storedEvent{lsn: tb.GetCommitLsn(), seq: tb.GetFirstSeq() + uint32(i), gtid: tb.GetGtid(),
					at: tb.GetCommitTimeUs(), final: tb.GetFinal(), op: ev.GetOp(), before: rowStrings(ev.GetBefore()),
					schema: fmt.Sprint(ev.GetSchemaId())}
				if sc, ok := n.fsm.Schema(ev.GetSchemaId()); ok {
					se.table = sc.GetName()
				}
				r := ev.GetAfter()
				if r == nil {
					r = ev.GetBefore()
				}
				se.values = rowStrings(r)
				out = append(out, se)
			}
		}
	}
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	waitForDiag(t, what, timeout, cond, func() string { return "" })
}

// waitForDiag is waitFor that says more on a timeout.
func waitForDiag(t *testing.T, what string, timeout time.Duration, cond func() bool, diag func() string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s %s", what, diag())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// diag describes the source and the stored position for a timeout.
func diag(src *Source, n *testNode, e *msEnv) func() string {
	return func() string {
		state, msg := src.Health()
		return fmt.Sprintf("(%d events; source %s %q; stored %+v; database ends at %s)",
			len(n.events()), state, msg, n.fsm.Source(), e.maxLSN())
	}
}

// waitStarted waits until the cluster stored its start position: changes
// after it are captured.
func waitStarted(t *testing.T, n *testNode) {
	t.Helper()
	waitFor(t, "start position", captureWait, func() bool { return n.fsm.Source().MySQL })
}

func TestIngestChanges(t *testing.T) {
	e := newMsEnv(t)
	e.exec("CREATE TABLE dbo.other (id int PRIMARY KEY)")
	e.enable("dbo", "other", "")
	n := startNode(t, t.TempDir())
	cfg := e.config(Limits{})
	cfg.Tables = []string{"dbo.orders"}
	runSource(t, cfg, n)
	waitStarted(t, n)

	e.exec("INSERT INTO dbo.orders VALUES (1, N'a'), (2, N'b')")
	e.exec("UPDATE dbo.orders SET note = N'c' WHERE id = 1")
	e.exec("DELETE FROM dbo.orders WHERE id = 2")
	// The server's clock, not ours: an emulated SQL Server's clock can lag
	// the host's under load. What is tested is the time zone conversion.
	var start time.Time
	if err := e.db.QueryRow("SELECT SYSUTCDATETIME()").Scan(&start); err != nil {
		t.Fatal(err)
	}

	waitFor(t, "4 events", captureWait, func() bool { return len(n.events()) == 4 })
	evs := n.events()
	want := []struct {
		op     pb.Op
		values string
	}{{pb.Op_OP_INSERT, "1 a"}, {pb.Op_OP_INSERT, "2 b"}, {pb.Op_OP_UPDATE, "1 c"}, {pb.Op_OP_DELETE, "2 b"}}
	for i, w := range want {
		g := evs[i]
		if g.op != w.op || strings.Join(g.values, " ") != w.values || g.table != "orders" || gtid.FlavorOf(g.gtid) != gtid.MSSQL {
			t.Fatalf("event %d: got %+v, want %+v", i, g, w)
		}
	}
	if strings.Join(evs[2].before, " ") != "1 a" {
		t.Fatalf("old row of the update: %v", evs[2].before)
	}
	// Each statement was its own transaction: seq restarts, numbers grow.
	if evs[0].seq != 0 || evs[1].seq != 1 || evs[0].gtid != evs[1].gtid || evs[2].seq != 0 ||
		!(evs[0].lsn < evs[2].lsn && evs[2].lsn < evs[3].lsn) {
		t.Fatalf("keys: %+v", evs)
	}
	// Commit times are UTC and recent.
	for _, ev := range evs {
		at := time.UnixMicro(ev.at)
		if d := start.Sub(at); d < -5*time.Second || d > time.Minute {
			t.Fatalf("commit time %v, the server's clock said %v (UTC) after the inserts", at, start)
		}
	}
	src := n.fsm.Source()
	pos := gtid.MustParsePos(src.GTIDSet)
	for _, ev := range evs {
		if !pos.Contains(ev.gtid) {
			t.Fatalf("stored position %s lacks %s", src.GTIDSet, ev.gtid)
		}
	}
	// Changes of a table with a capture instance but not captured move the
	// position to the end of the change tables.
	e.exec("INSERT INTO dbo.other VALUES (1)")
	waitFor(t, "position at the end", captureWait, func() bool {
		return n.fsm.Source().GTIDSet == e.maxLSN().String() && e.maxLSN().Compare(pos.LSN()) > 0
	})
	if a := n.fsm.Source().Anomalies; a != 0 {
		t.Fatalf("%d anomalies", a)
	}
	sc, ok := n.fsm.TableSchema("dbo", "orders")
	if !ok || len(sc.GetColumns()) != 2 || !sc.GetColumns()[0].GetKey() || sc.GetColumns()[1].GetKey() ||
		sc.GetColumns()[1].GetSourceType() != "nvarchar(100)" || sc.GetColumns()[1].GetTypeOid() != oidText ||
		sc.GetColumns()[0].GetTypeOid() != oidInt4 || sc.GetReplicaIdentity() != replicaIdentityFull {
		t.Fatalf("schema %v", sc)
	}
}

func TestColumnTypes(t *testing.T) {
	e := newMsEnv(t)
	e.exec(`CREATE TABLE dbo.types (
		id bigint PRIMARY KEY, b bit, ti tinyint, si smallint, i int, d decimal(10,3), n numeric(5,0),
		m money, sm smallmoney, r real, f float, dt date, tm time(3), dt1 datetime, dt2 datetime2,
		sdt smalldatetime, dto datetimeoffset(2), c char(3), vc varchar(20), nc nchar(2), nv nvarchar(max),
		tx text, ntx ntext, bn binary(2), vb varbinary(4), img image, u uniqueidentifier, x xml)`)
	e.enable("dbo", "types", "")
	n := startNode(t, t.TempDir())
	runSource(t, e.config(Limits{}), n)
	waitStarted(t, n)
	e.exec(`INSERT INTO dbo.types VALUES (-9223372036854775808, 1, 255, -32768, 2147483647, -1234567.891, 99999,
		922337203685477.5807, -214748.3648, 1.5, -2.25, '2024-02-29', '23:59:58.123', '2024-01-02 03:04:05.997',
		'2024-01-02 03:04:05.1234567', '2024-01-02 03:04:00', '2024-01-02 03:04:05.12 +02:00', 'ab', 'héllo', N'é',
		N'日本語', 'old text', N'ñ', 0x0102, 0x01020304, 0xFF, '6F9619FF-8B86-D011-B42D-00C04FC964FF', '<a>1</a>')`)
	e.exec(`INSERT INTO dbo.types (id) VALUES (1)`)
	waitFor(t, "2 events", captureWait, func() bool { return len(n.events()) == 2 })
	evs := n.events()
	want := []string{"-9223372036854775808", "t", "255", "-32768", "2147483647", "-1234567.891", "99999",
		"922337203685477.5807", "-214748.3648", "1.5", "-2.25", "2024-02-29", "23:59:58.123", "2024-01-02 03:04:05.997",
		"2024-01-02 03:04:05.123456", "2024-01-02 03:04:00", "2024-01-02 01:04:05.12+00", "ab ", "héllo", "é ",
		"日本語", "old text", "ñ", `\x0102`, `\x01020304`, `\xff`, "6f9619ff-8b86-d011-b42d-00c04fc964ff", "<a>1</a>"}
	got := evs[0].values
	if len(got) != len(want) {
		t.Fatalf("%d values: %q", len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("column %d: %q, want %q", i, got[i], want[i])
		}
	}
	for i, v := range evs[1].values {
		if i > 0 && v != "<null>" {
			t.Errorf("column %d of the NULL row: %q", i, v)
		}
	}
	sc, _ := n.fsm.TableSchema("dbo", "types")
	var types []string
	for _, c := range sc.GetColumns() {
		types = append(types, fmt.Sprintf("%s:%d", c.GetSourceType(), c.GetTypeOid()))
	}
	wantTypes := "bigint:20 bit:16 tinyint:21 smallint:21 int:23 decimal(10,3):1700 decimal(5,0):1700 money:1700 " +
		"smallmoney:1700 real:700 float:701 date:1082 time(3):1083 datetime:1114 datetime2:1114 smalldatetime:1114 " +
		"datetimeoffset(2):1184 char(3):25 varchar(20):25 nchar(2):25 nvarchar(max):25 text:25 ntext:25 binary(2):17 " +
		"varbinary(4):17 image:17 uniqueidentifier:2950 xml:25"
	if g := strings.Join(types, " "); g != wantTypes {
		t.Fatalf("types\n got %s\nwant %s", g, wantTypes)
	}
}

// health waits until the source reports state.
func waitHealth(t *testing.T, src *Source, state string) string {
	t.Helper()
	var msg string
	waitFor(t, "source "+state, captureWait, func() bool {
		s, err := src.Health()
		msg = err
		return s == state
	})
	return msg
}

func TestLargeTransactionAndTables(t *testing.T) {
	e := newMsEnv(t)
	e.exec("CREATE TABLE dbo.lines (id int PRIMARY KEY, order_id int)")
	e.enable("dbo", "lines", "")
	n := startNode(t, t.TempDir())
	runSource(t, e.config(Limits{MaxEvents: 3}), n)
	waitStarted(t, n)
	// One transaction over two tables, interleaved: commit order holds
	// across them, and it is split into batches of three.
	e.exec(`BEGIN TRANSACTION;
		INSERT INTO dbo.orders VALUES (1, N'a');
		INSERT INTO dbo.lines VALUES (10, 1);
		INSERT INTO dbo.orders VALUES (2, N'b');
		INSERT INTO dbo.lines VALUES (20, 2), (21, 2);
		UPDATE dbo.orders SET note = N'z';
		DELETE FROM dbo.lines WHERE id = 21;
		COMMIT`)
	waitFor(t, "8 events", captureWait, func() bool { return len(n.events()) == 8 })
	evs := n.events()
	var got []string
	for i, ev := range evs {
		got = append(got, fmt.Sprintf("%s:%s:%s", ev.table, strings.TrimPrefix(ev.op.String(), "OP_"), strings.Join(ev.values, ",")))
		if ev.seq != uint32(i) || ev.gtid != evs[0].gtid || ev.lsn != evs[0].lsn || ev.final != (i >= 6) {
			t.Fatalf("event %d: %+v", i, ev)
		}
	}
	want := "orders:INSERT:1,a lines:INSERT:10,1 orders:INSERT:2,b lines:INSERT:20,2 lines:INSERT:21,2 " +
		"orders:UPDATE:1,z orders:UPDATE:2,z lines:DELETE:21,2"
	if g := strings.Join(got, " "); g != want {
		t.Fatalf("events\n got %s\nwant %s", g, want)
	}
	if src := n.fsm.Source(); src.PartialLSN != 0 || src.PartialGTID != "" || src.GTIDSet != evs[0].gtid {
		t.Fatalf("position %+v", src)
	}
}

// TestResumePartial stores the first part of a transaction by hand, as a
// leader that died mid-transaction would have, and checks that the source
// continues with the rest.
func TestResumePartial(t *testing.T) {
	e := newMsEnv(t)
	n := startNode(t, t.TempDir())
	_, stop := runSource(t, e.config(Limits{}), n)
	waitStarted(t, n)
	stop()
	start := n.fsm.Source()
	e.exec("INSERT INTO dbo.orders VALUES (1, N'a'), (2, N'b'), (3, N'c'), (4, N'd'), (5, N'e')")
	var lsn gtid.LSN
	startLSN, err := gtid.ParseLSN(start.GTIDSet)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the transaction in the change table", captureWait, func() bool {
		lsn = e.maxLSN()
		return lsn.Compare(startLSN) > 0
	})
	first := &pb.TxBatch{CommitLsn: start.CommitLSN + 1, EndLsn: start.CommitLSN + 1, Gtid: lsn.String(),
		Events: []*pb.Event{{Op: pb.Op_OP_INSERT}, {Op: pb.Op_OP_INSERT}}}
	data, err := fsm.EncodeTxBatch(first)
	if err != nil {
		t.Fatal(err)
	}
	st, _ := n.node.Status(context.Background())
	p, err := n.node.ProposeAsync(context.Background(), st.Term, data)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if src := n.fsm.Source(); src.PartialGTID != lsn.String() || src.PartialNextSeq != 2 {
		t.Fatalf("partial position %+v", src)
	}
	runSource(t, e.config(Limits{}), n)
	waitFor(t, "5 events", captureWait, func() bool { return len(n.events()) == 5 })
	evs := n.events()
	for i, ev := range evs {
		if ev.seq != uint32(i) || ev.lsn != start.CommitLSN+1 || (i >= 2 && ev.values[0] != fmt.Sprint(i+1)) {
			t.Fatalf("event %d: %+v", i, ev)
		}
	}
	if src := n.fsm.Source(); src.PartialGTID != "" || src.GTIDSet != lsn.String() || src.Anomalies != 0 {
		t.Fatalf("position %+v", src)
	}
}

// TestRestartNoLossNoDuplicates stops and starts the source while a writer
// runs: every row arrives once.
func TestRestartNoLossNoDuplicates(t *testing.T) {
	e := newMsEnv(t)
	n := startNode(t, t.TempDir())
	src, stop := runSource(t, e.config(Limits{MaxEvents: 2}), n)
	waitStarted(t, n)
	const rows = 60
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= rows; i++ {
			if _, err := e.db.Exec("INSERT INTO dbo.orders VALUES (@p1, N'x'), (@p2, N'y')", 2*i, 2*i+1); err != nil {
				t.Error(err)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	for range 3 {
		time.Sleep(400 * time.Millisecond)
		stop()
		src, stop = runSource(t, e.config(Limits{MaxEvents: 2}), n)
	}
	<-done
	waitForDiag(t, "every row", 2*captureWait, func() bool { return len(n.events()) >= 2*rows }, diag(src, n, e))
	time.Sleep(time.Second)
	seen := map[string]bool{}
	for _, ev := range n.events() {
		if seen[ev.values[0]] {
			t.Fatalf("row %s twice", ev.values[0])
		}
		seen[ev.values[0]] = true
	}
	if len(seen) != 2*rows || n.fsm.Source().Anomalies != 0 {
		t.Fatalf("%d rows, %d anomalies", len(seen), n.fsm.Source().Anomalies)
	}
}

// TestNewTableAndDefinitionChange enables a table while the source runs and
// changes a table's definition the SQL Server way: a second capture
// instance, then the old one dropped.
func TestNewTableAndDefinitionChange(t *testing.T) {
	e := newMsEnv(t)
	n := startNode(t, t.TempDir())
	runSource(t, e.config(Limits{}), n)
	waitStarted(t, n)
	e.exec("INSERT INTO dbo.orders VALUES (1, N'a')")
	e.exec("CREATE TABLE dbo.late (id int PRIMARY KEY)")
	e.enable("dbo", "late", "")
	e.exec("INSERT INTO dbo.late VALUES (7)")
	waitFor(t, "2 events", captureWait, func() bool { return len(n.events()) == 2 })

	e.exec("ALTER TABLE dbo.orders ADD qty int NULL")
	e.exec("INSERT INTO dbo.orders VALUES (2, N'b', 5)") // old instance: no qty
	e.enable("dbo", "orders", "dbo_orders_v2")
	e.exec("INSERT INTO dbo.orders VALUES (3, N'c', 6)") // both instances
	waitFor(t, "4 events", captureWait, func() bool { return len(n.events()) == 4 })
	e.exec("EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'orders', @capture_instance = N'dbo_orders'")
	e.exec("UPDATE dbo.orders SET qty = 7 WHERE id = 3")
	waitFor(t, "5 events", captureWait, func() bool { return len(n.events()) == 5 })
	time.Sleep(time.Second)
	var got []string
	for _, ev := range n.events() {
		got = append(got, ev.table+":"+strings.Join(ev.values, ","))
	}
	// Row 3 comes from the old instance (it covered the position); the
	// update from the new one, with qty.
	want := "orders:1,a late:7 orders:2,b orders:3,c orders:3,c,7"
	if g := strings.Join(got, " "); g != want {
		t.Fatalf("events\n got %s\nwant %s", g, want)
	}
}

func TestCleanupLosesChanges(t *testing.T) {
	e := newMsEnv(t)
	n := startNode(t, t.TempDir())
	_, stop := runSource(t, e.config(Limits{}), n)
	waitStarted(t, n)
	stop()
	e.exec("INSERT INTO dbo.orders VALUES (1, N'a')")
	time.Sleep(1500 * time.Millisecond)
	e.exec("INSERT INTO dbo.orders VALUES (2, N'b')")
	var last gtid.LSN
	waitFor(t, "both captured", captureWait, func() bool {
		var c int
		e.db.QueryRow("SELECT COUNT(*) FROM cdc.dbo_orders_CT").Scan(&c)
		last = e.maxLSN()
		return c == 2
	})
	// The cleanup removes everything before the second insert, as the
	// cleanup job does: change rows and commit times.
	e.exec("EXEC sys.sp_cdc_cleanup_change_table @capture_instance = N'dbo_orders', @low_water_mark = @p1, @threshold = 5000", last[:])
	e.exec("DELETE FROM cdc.lsn_time_mapping WHERE start_lsn < @p1", last[:])
	src, _ := runSource(t, e.config(Limits{}), n)
	if msg := waitHealth(t, src, "failed"); !strings.Contains(msg, "no longer have changes") {
		t.Fatalf("error %q", msg)
	}
	if len(n.events()) != 0 {
		t.Fatal("stored changes after a gap")
	}

	// A source reset accepts the gap (design D41): the first insert is gone,
	// the second is still there and is read, and so is what follows.
	before := n.fsm.Source()
	_, r, err := src.Reset(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if r.GetPreviousGtidSet() != before.GTIDSet || r.GetGtidSet() != (gtid.LSN{}).String() || !strings.Contains(r.GetReason(), "no longer have") {
		t.Fatalf("reset %+v (stored %s)", r, before.GTIDSet)
	}
	if _, _, err := src.Reset(context.Background()); !errors.Is(err, ErrNotFailed) {
		t.Fatalf("second reset: %v", err)
	}
	e.exec("INSERT INTO dbo.orders VALUES (3, N'c')")
	waitFor(t, "rows 2 and 3", captureWait, func() bool { return len(n.rows()) == 2 })
	if evs := n.rows(); evs[0].values[0] != "2" || evs[1].values[0] != "3" {
		t.Fatalf("after the reset: %+v", evs)
	}
	if a := n.fsm.Source().Anomalies; a != 0 {
		t.Fatalf("%d anomalies", a)
	}
}

// TestResetDiverged points a cluster at another database, whose change
// tables end before the stored position: ingest stops, and a reset moves
// to that database's end.
func TestResetDiverged(t *testing.T) {
	a := newMsEnv(t)
	n := startNode(t, t.TempDir())
	_, stop := runSource(t, a.config(Limits{}), n)
	waitStarted(t, n)
	for i := range 20 {
		a.exec("INSERT INTO dbo.orders VALUES (@p1, N'a')", i)
	}
	waitFor(t, "20 events", captureWait, func() bool { return len(n.events()) == 20 })
	stop()
	b := newMsEnv(t)
	waitFor(t, "b's capture job", captureWait, func() bool { return !b.maxLSN().IsZero() })
	if b.maxLSN().String() >= n.fsm.Source().GTIDSet {
		t.Skipf("the new database's LSNs (%s) are not behind the old one's (%s)", b.maxLSN(), n.fsm.Source().GTIDSet)
	}
	src, _ := runSource(t, b.config(Limits{}), n)
	if msg := waitHealth(t, src, "failed"); !strings.Contains(msg, "not one of this database") {
		t.Fatalf("error %q", msg)
	}
	_, r, err := src.Reset(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if l, _ := gtid.ParseLSN(r.GetGtidSet()); l.Compare(b.maxLSN()) > 0 || l.Compare(gtid.MustParsePos(r.GetPreviousGtidSet()).LSN()) >= 0 {
		t.Fatalf("reset to %s, b ends at %s", r.GetGtidSet(), b.maxLSN())
	}
	b.exec("INSERT INTO dbo.orders VALUES (100, N'b')")
	waitFor(t, "b's row", captureWait, func() bool { evs := n.rows(); return len(evs) == 21 && evs[20].values[0] == "100" })
}

// TestLeastPrivilege reads changes with a login that may only SELECT the
// captured table (no gating role): what the README promises is enough.
func TestLeastPrivilege(t *testing.T) {
	e := newMsEnv(t)
	login := "cv_" + e.name
	const pw = "Least-Priv-1"
	if _, err := e.admin.Exec("CREATE LOGIN " + login + " WITH PASSWORD = '" + pw + "', CHECK_POLICY = OFF"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.admin.Exec("DROP LOGIN " + login) })
	e.exec("CREATE USER " + login + " FOR LOGIN " + login)
	e.exec("GRANT SELECT ON dbo.orders TO " + login)
	u, _ := url.Parse(e.url)
	u.User = url.UserPassword(login, pw)
	cfg := e.config(Limits{})
	cfg.URL = u.String()
	n := startNode(t, t.TempDir())
	runSource(t, cfg, n)
	waitStarted(t, n)
	e.exec("INSERT INTO dbo.orders VALUES (1, N'a')")
	e.exec("UPDATE dbo.orders SET note = N'b'")
	waitFor(t, "2 events", captureWait, func() bool { return len(n.events()) == 2 })
	t.Cleanup(func() {
		// The test database's connections of the login end with the source.
		e.admin.Exec("ALTER DATABASE " + e.name + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
	})
}
