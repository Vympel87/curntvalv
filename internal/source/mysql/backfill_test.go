package mysql

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gm "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/Vympel87/curntvalv/internal/fsm"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

// loggedEvent is a stored event with its schema.
type loggedEvent struct {
	ev     *pb.Event
	schema *pb.Schema
}

func (n *testNode) logged() []loggedEvent {
	n.t.Helper()
	var out []loggedEvent
	from := uint64(0)
	for {
		es, err := n.node.ReadCommitted(context.Background(), from, 500)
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
			for _, ev := range tb.GetEvents() {
				if ok {
					sc, _ := n.fsm.Schema(ev.GetSchemaId())
					out = append(out, loggedEvent{ev: ev, schema: sc})
				}
			}
		}
	}
}

// loggedAll returns every stored event, also those without a schema.
func (n *testNode) loggedAll() []*pb.Event {
	n.t.Helper()
	var out []*pb.Event
	from := uint64(0)
	for {
		es, err := n.node.ReadCommitted(context.Background(), from, 500)
		if err != nil {
			n.t.Fatal(err)
		}
		if len(es) == 0 {
			return out
		}
		for _, e := range es {
			from = e.Index + 1
			if tb, ok, _ := fsm.DecodeTxBatch(e.Data); ok {
				out = append(out, tb.GetEvents()...)
			}
		}
	}
}

// replay applies the stored events of table in log order, the way a
// consumer keyed by the first column would, and returns id → note.
func replay(evs []loggedEvent, table string) map[string]string {
	rows := map[string]string{}
	val := func(r *pb.Row, i int) string { return string(r.GetValues()[i].GetData()) }
	for _, e := range evs {
		if e.schema.GetName() != table {
			continue
		}
		switch e.ev.GetOp() {
		case pb.Op_OP_INSERT, pb.Op_OP_UPDATE, pb.Op_OP_BACKFILL:
			if b := e.ev.GetBefore(); b != nil {
				delete(rows, val(b, 0))
			}
			rows[val(e.ev.GetAfter(), 0)] = val(e.ev.GetAfter(), 1)
		case pb.Op_OP_DELETE:
			delete(rows, val(e.ev.GetBefore(), 0))
		case pb.Op_OP_TRUNCATE:
			clear(rows)
		}
	}
	return rows
}

func (e *myEnv) tableRows(c *client.Conn) map[string]string {
	e.t.Helper()
	r, err := c.Execute("SELECT id, note FROM " + e.db + ".orders")
	if err != nil {
		e.t.Fatal(err)
	}
	out := map[string]string{}
	for i := range r.RowNumber() {
		id, _ := r.GetString(i, 0)
		note, _ := r.GetString(i, 1)
		out[id] = note
	}
	return out
}

func (e *myEnv) backfillOf(n *testNode, table string) *pb.Backfill {
	return findBackfill(n.fsm.Backfills(), e.db+"."+table)
}

func (e *myEnv) waitBackfill(n *testNode, table string, state pb.BackfillState) *pb.Backfill {
	e.t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for e.backfillOf(n, table).GetState() != state {
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out waiting for backfill %s: %v", state, e.backfillOf(n, table))
		}
		time.Sleep(20 * time.Millisecond)
	}
	return e.backfillOf(n, table)
}

// backfilled counts the stored backfill events per id.
func backfilled(n *testNode) map[string]int {
	got := map[string]int{}
	for _, ev := range n.events() {
		if ev.op == pb.Op_OP_BACKFILL {
			got[ev.values[0]]++
		}
	}
	return got
}

func (e *myEnv) fill(from, to int) {
	e.t.Helper()
	e.recursionLimit()
	e.exec(fmt.Sprintf("INSERT INTO %s.orders WITH RECURSIVE g(n) AS (SELECT %d UNION ALL SELECT n + 1 FROM g WHERE n < %d) "+
		"SELECT n, concat('n', n) FROM g", e.db, from, to))
}

func (e *myEnv) conn() *client.Conn {
	e.t.Helper()
	c, err := parseURL(e.url)
	if err != nil {
		e.t.Fatal(err)
	}
	conn, err := client.Connect(c.addr, c.user, c.password, "")
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { conn.Close() })
	return conn
}

// withWatermark puts the watermark table in the test's database.
func (e *myEnv) withWatermark(cfg Config) Config {
	cfg.WatermarkTable = e.db + "." + DefaultWatermarkTable
	return cfg
}

func TestBackfillCopiesExistingRows(t *testing.T) {
	e := newMyEnv(t)
	e.fill(1, 250)
	n := startNode(t, t.TempDir())
	src, _ := runSource(t, e.withWatermark(e.config(Limits{MaxEvents: 100})), n)
	waitStarted(t, n)
	idx, names, err := src.StartBackfill(context.Background(), []string{e.db + ".orders"})
	if err != nil || idx == 0 || len(names) != 1 || names[0] != e.db+".orders" {
		t.Fatalf("StartBackfill: %d %v %v", idx, names, err)
	}
	bf := e.waitBackfill(n, "orders", pb.BackfillState_BACKFILL_STATE_DONE)
	if bf.GetRows() != 250 || string(bf.GetLastKey()[0]) != "250" {
		t.Fatalf("backfill %v", bf)
	}
	got := backfilled(n)
	for i := 1; i <= 250; i++ {
		if got[fmt.Sprint(i)] != 1 {
			t.Fatalf("row %d backfilled %d times", i, got[fmt.Sprint(i)])
		}
	}
	// The watermark table is not captured, and its writes stay out of the
	// position's way.
	for _, ev := range n.events() {
		if ev.table != "orders" {
			t.Fatalf("event of %s", ev.table)
		}
	}
	waitFor(t, "position past the watermarks", 5*time.Second, func() bool { return n.fsm.Source().GTIDSet == e.serverExecuted().String() })
	if a := n.fsm.Source().Anomalies; a != 0 {
		t.Fatalf("%d anomalies", a)
	}
}

// Writers change the rows just ahead of the backfill; a consumer replaying
// the log must end with exactly the table (design D36).
func TestBackfillWithConcurrentWrites(t *testing.T) {
	e := newMyEnv(t)
	e.fill(1, 3000)
	n := startNode(t, t.TempDir())
	src, _ := runSource(t, e.withWatermark(e.config(Limits{MaxEvents: 100})), n)
	waitStarted(t, n)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait() })
	for w := range 3 {
		c := e.conn()
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(1, uint64(w)))
			for i := 0; ctx.Err() == nil; i++ {
				id := r.IntN(3500) + 1
				if k := e.backfillOf(n, "orders").GetLastKey(); len(k) == 1 && r.IntN(4) > 0 {
					fmt.Sscan(string(k[0]), &id)
					id += r.IntN(150) + 1
				}
				var q string
				switch r.IntN(4) {
				case 0:
					q = fmt.Sprintf("DELETE FROM %s.orders WHERE id = %d", e.db, id)
				case 1:
					q = fmt.Sprintf("INSERT INTO %s.orders VALUES (%d, 'w%d.%d') ON DUPLICATE KEY UPDATE note = 'w%d.%d'", e.db, id, w, i, w, i)
				case 2: // move a row to a new key
					q = fmt.Sprintf("UPDATE %s.orders SET id = %d WHERE id = %d", e.db, 10_000+w*1_000_000+i, id)
				default:
					q = fmt.Sprintf("UPDATE %s.orders SET note = 'u%d.%d' WHERE id = %d", e.db, w, i, id)
				}
				if _, err := c.Execute(q); err != nil {
					var me *gm.MyError
					if errors.As(err, &me) && (me.Code == gm.ER_LOCK_DEADLOCK || me.Code == gm.ER_DUP_ENTRY) {
						continue // writers collided; nothing was written
					}
					t.Errorf("%s: %v", q, err)
					return
				}
			}
		}()
	}
	if _, _, err := src.StartBackfill(context.Background(), []string{e.db + ".orders"}); err != nil {
		t.Fatal(err)
	}
	e.waitBackfill(n, "orders", pb.BackfillState_BACKFILL_STATE_DONE)
	cancel()
	wg.Wait()
	e.exec("INSERT INTO " + e.db + ".orders VALUES (-1, 'end')")
	waitFor(t, "stream caught up", 30*time.Second, func() bool { return replay(n.logged(), "orders")["-1"] == "end" })
	got, want := replay(n.logged(), "orders"), e.tableRows(e.c)
	for id, note := range want {
		if got[id] != note {
			t.Errorf("row %s: replayed %q, table %q", id, got[id], note)
		}
	}
	for id := range got {
		if _, ok := want[id]; !ok {
			t.Errorf("row %s replayed but not in the table", id)
		}
	}
	for id, c := range backfilled(n) {
		if c > 1 {
			t.Errorf("row %s backfilled %d times", id, c)
		}
	}
}

func TestBackfillResumesAfterRestart(t *testing.T) {
	e := newMyEnv(t)
	e.fill(1, 2000)
	dir := t.TempDir()
	n := startNode(t, dir)
	cfg := e.withWatermark(e.config(Limits{MaxEvents: 50}))
	src, stop := runSource(t, cfg, n)
	waitStarted(t, n)
	if _, _, err := src.StartBackfill(context.Background(), []string{e.db + ".orders"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "some chunks", 30*time.Second, func() bool { return e.backfillOf(n, "orders").GetRows() >= 300 })
	stop()
	n.stop()
	n = startNode(t, dir)
	runSource(t, cfg, n)
	e.waitBackfill(n, "orders", pb.BackfillState_BACKFILL_STATE_DONE)
	got := backfilled(n)
	for i := 1; i <= 2000; i++ {
		if got[fmt.Sprint(i)] != 1 {
			t.Fatalf("row %d backfilled %d times", i, got[fmt.Sprint(i)])
		}
	}
}

func TestBackfillStartAndCancel(t *testing.T) {
	e := newMyEnv(t)
	e.exec("CREATE TABLE " + e.db + ".nokey (a int)")
	e.exec("CREATE TABLE " + e.db + ".fkey (f float PRIMARY KEY)")
	n := startNode(t, t.TempDir())
	src, _ := runSource(t, e.withWatermark(e.config(Limits{MaxEvents: 1})), n)
	waitStarted(t, n)
	ctx := context.Background()
	waitFor(t, "leader", 5*time.Second, func() bool { _, err := src.leaderTerm(ctx); return err == nil })
	for _, bad := range []string{e.db + ".nokey", e.db + ".fkey", e.db + ".missing", "other_db.orders", "orders", e.db + "." + DefaultWatermarkTable} {
		if _, _, err := src.StartBackfill(ctx, []string{bad}); !errors.Is(err, ErrBackfillTable) {
			t.Errorf("StartBackfill(%s): %v", bad, err)
		}
	}
	if _, _, err := src.CancelBackfill(ctx, []string{"orders"}); !errors.Is(err, ErrNoBackfill) {
		t.Errorf("cancel without backfill: %v", err)
	}
	e.fill(1, 500)
	if _, _, err := src.StartBackfill(ctx, []string{e.db + ".orders"}); err != nil {
		t.Fatal(err)
	}
	if _, names, err := src.CancelBackfill(ctx, []string{"orders"}); err != nil || names[0] != e.db+".orders" {
		t.Fatalf("cancel: %v %v", names, err)
	}
	bf := e.waitBackfill(n, "orders", pb.BackfillState_BACKFILL_STATE_CANCELLED)
	if bf.GetRows() >= 500 {
		t.Fatalf("cancelled backfill copied everything: %v", bf)
	}
}

func TestBackfillInitial(t *testing.T) {
	e := newMyEnv(t)
	e.fill(1, 120)
	e.exec("CREATE TABLE " + e.db + ".nokey (a int)")
	n := startNode(t, t.TempDir())
	cfg := e.withWatermark(e.config(Limits{}))
	cfg.BackfillInitial = true
	runSource(t, cfg, n)
	e.waitBackfill(n, "orders", pb.BackfillState_BACKFILL_STATE_DONE)
	if bfs := n.fsm.Backfills(); len(bfs) != 1 {
		t.Fatalf("backfills %v", bfs)
	}
	if got := backfilled(n); len(got) != 120 {
		t.Fatalf("%d rows backfilled", len(got))
	}
}

// A backfilled row and the same row from the stream are equal: same
// schema id, same values (design D36).
func TestBackfillRowsMatchTheStream(t *testing.T) {
	e := newMyEnv(t)
	e.exec(`CREATE TABLE ` + e.db + `.types (
		id int PRIMARY KEY, ti tinyint, tu tinyint unsigned, si smallint unsigned, mi mediumint, iu int unsigned,
		bu bigint unsigned, d decimal(12,4), du decimal(5,2) unsigned, f float, dbl double,
		bt bit(10), y year, dt date, tm time(3), dtm datetime(6), dt0 datetime, ts timestamp(2) NULL,
		c char(3), vc varchar(20), tx text, bn binary(3), vb varbinary(4), bl blob,
		e enum('red','gr''een'), st set('a','b','c'), j json, l1 varchar(10) CHARACTER SET latin1,
		zd date, nul int, gen int GENERATED ALWAYS AS (id * 2) STORED)`)
	values := `-128, 255, 65535, -8388608, 4294967295, 18446744073709551615, -12345678.1234, 999.99, 1.25, 3.141592653589793,
		b'1000000001', 1999, '2024-02-29', '-12:34:56.789', '2024-02-29 23:59:59.123456', '2024-02-29 01:02:03',
		'2024-02-29 07:00:00.25', 'ab', 'héllo', 'some text', x'0102', x'ff', x'00ff', 'gr''een', 'a,c',
		'{"k": [1, 2.5, "x"], "a": {"b": null}, "long key": true, "b": 1.0, "aa": [], "é": "ü"}', 'café', '2024-01-01', NULL`
	cols := "ti, tu, si, mi, iu, bu, d, du, f, dbl, bt, y, dt, tm, dtm, dt0, ts, c, vc, tx, bn, vb, bl, e, st, j, l1, zd, nul"
	e.exec(`SET SESSION sql_mode = ''`)
	e.exec(`SET time_zone = '+07:00'`)
	e.exec(`INSERT INTO ` + e.db + `.types (id, ` + cols + `) VALUES (1, ` + values + `)`)
	n := startNode(t, t.TempDir())
	src, _ := runSource(t, e.withWatermark(e.config(Limits{})), n)
	waitStarted(t, n)
	e.exec(`INSERT INTO ` + e.db + `.types (id, ` + cols + `) VALUES (2, ` + values + `)`)
	if _, _, err := src.StartBackfill(context.Background(), []string{e.db + ".types"}); err != nil {
		t.Fatal(err)
	}
	e.waitBackfill(n, "types", pb.BackfillState_BACKFILL_STATE_DONE)
	var stream, back *pb.Event
	for _, le := range n.logged() {
		if le.schema.GetName() != "types" {
			continue
		}
		id := string(le.ev.GetAfter().GetValues()[0].GetData())
		switch {
		case le.ev.GetOp() == pb.Op_OP_INSERT && id == "2":
			stream = le.ev
		case le.ev.GetOp() == pb.Op_OP_BACKFILL && id == "1":
			back = le.ev
		}
	}
	if stream == nil || back == nil {
		t.Fatalf("stream %v, backfill %v", stream, back)
	}
	if stream.GetSchemaId() != back.GetSchemaId() {
		sa, _ := n.fsm.Schema(stream.GetSchemaId())
		sb, _ := n.fsm.Schema(back.GetSchemaId())
		t.Fatalf("schemas differ:\nstream   %v\nbackfill %v", sa, sb)
	}
	sc, _ := n.fsm.Schema(stream.GetSchemaId())
	sv, bv := stream.GetAfter().GetValues(), back.GetAfter().GetValues()
	for i, c := range sc.GetColumns() {
		if c.GetName() == "id" || c.GetName() == "gen" {
			continue
		}
		if sv[i].GetKind() != bv[i].GetKind() || string(sv[i].GetData()) != string(bv[i].GetData()) {
			t.Errorf("column %s (%s): stream %v %q, backfill %v %q", c.GetName(), c.GetSourceType(),
				sv[i].GetKind(), sv[i].GetData(), bv[i].GetKind(), bv[i].GetData())
		}
	}
	// MySQL's key order (length, then bytes), its doubles, no spaces.
	want := `{"a":{"b":null},"b":1.0,"k":[1,2.5,"x"],"aa":[],"é":"ü","long key":true}`
	if e.mariaDB() {
		want = `{"k": [1, 2.5, "x"], "a": {"b": null}, "long key": true, "b": 1.0, "aa": [], "é": "ü"}` // text, as written
	}
	if j := string(bv[26].GetData()); j != want {
		t.Errorf("json %s, want %s", j, want)
	}
}

func TestParseList(t *testing.T) {
	cases := map[string]string{
		"enum('a','b')":       "a|b",
		"set('x','it''s','')": "x|it's|",
		"enum('a,b','c)')":    "a,b|c)",
		"varchar(10)":         "",
		"enum()":              "",
	}
	for in, want := range cases {
		if got := strings.Join(parseList(in), "|"); got != want {
			t.Errorf("parseList(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestWindow(t *testing.T) {
	s := &pb.Schema{Id: 1, Columns: []*pb.Column{{Name: "id", Key: true}, {Name: "note"}}}
	row := func(id string) *pb.Row {
		return &pb.Row{Values: []*pb.Value{text(id), text("x")}}
	}
	w := &window{}
	c := &chunk{nonce: "n1", table: "db.t"}
	w.begin(c)
	w.observe("db.t", s, row("1")) // before the low watermark: ignored
	if w.watermark("low other") != nil || w.watermark("low n1") != nil {
		t.Fatal("low watermark returned a chunk")
	}
	w.observe("db.t", s, row("2"), nil)
	w.observe("db.other", s, row("3"))
	k := func(id string) string { k, _ := rowKey(s, row(id)); return k }
	w.fill(c, s, []*pb.Row{row("1"), row("2"), row("3")}, []string{k("1"), k("2"), k("3")}, [][]byte{[]byte("3")}, true)
	got := w.watermark("high n1")
	if got != c || len(c.events()) != 2 {
		t.Fatalf("chunk %v, events %v", got, c.events())
	}
	// Invalidations.
	for name, f := range map[string]func(w *window){
		"truncate": func(w *window) { w.observe("db.t", nil) },
		"ddl":      func(w *window) { w.fail("DDL") },
		"no key":   func(w *window) { w.observe("db.t", s, &pb.Row{Values: []*pb.Value{null(), text("x")}}) },
	} {
		w := &window{}
		c := &chunk{nonce: "n", table: "db.t"}
		w.begin(c)
		w.watermark("low n")
		f(w)
		w.fill(c, s, nil, nil, nil, true)
		if w.watermark("high n") != nil || <-c.outcome == "" {
			t.Errorf("%s: chunk not given up", name)
		}
	}
	// High before low, rows not read, replaced.
	w = &window{}
	c = &chunk{nonce: "n", table: "db.t"}
	w.begin(c)
	if w.watermark("high n") != nil || <-c.outcome == "" {
		t.Error("high before low")
	}
	c = &chunk{nonce: "n", table: "db.t"}
	w.begin(c)
	w.watermark("low n")
	if w.watermark("high n") != nil || <-c.outcome == "" {
		t.Error("not read")
	}
	c = &chunk{nonce: "a", table: "db.t"}
	w.begin(c)
	w.begin(&chunk{nonce: "b"})
	if <-c.outcome != "replaced" {
		t.Error("replaced")
	}
}

// MariaDB's own types (design D38): UUID and INET6 arrive as their stored
// bytes, JSON as text, and a table with them cannot be backfilled.
func TestMariaDBTypes(t *testing.T) {
	e := newMyEnv(t)
	if !e.mariaDB() {
		t.Skip("MariaDB only")
	}
	e.exec("CREATE TABLE " + e.db + ".m (id int PRIMARY KEY, u uuid, i6 inet6, j json)")
	n := startNode(t, t.TempDir())
	src, _ := runSource(t, e.withWatermark(e.config(Limits{})), n)
	waitStarted(t, n)
	e.exec("INSERT INTO " + e.db + ".m VALUES (1, '123e4567-e89b-12d3-a456-426614174000', '::1', '{\"a\": 1}')")
	waitFor(t, "row", 10*time.Second, func() bool { return len(n.events()) == 1 })
	v := n.events()[0].values
	if !strings.HasPrefix(v[1], `\x`) || len(v[1]) != 2+32 || !strings.HasPrefix(v[2], `\x`) || len(v[2]) != 2+32 || v[3] != `{"a": 1}` {
		t.Fatalf("values %q", v)
	}
	sc, _ := n.fsm.TableSchema(e.db, "m")
	if sc.GetColumns()[1].GetTypeOid() != oidBytea || sc.GetColumns()[3].GetTypeOid() != oidText {
		t.Fatalf("schema %v", sc)
	}
	if _, _, err := src.StartBackfill(context.Background(), []string{e.db + ".m"}); !errors.Is(err, ErrBackfillTable) {
		t.Fatalf("backfill of uuid columns: %v", err)
	}
}
