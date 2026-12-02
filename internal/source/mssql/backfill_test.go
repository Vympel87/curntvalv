package mssql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

// watermarkTable creates the watermark table with its capture instance,
// as an operator would (design D40).
func (e *msEnv) watermarkTable() {
	e.t.Helper()
	e.exec("CREATE TABLE dbo.curntvalv_watermark (id tinyint PRIMARY KEY, mark varchar(64) NOT NULL)")
	e.enable("dbo", "curntvalv_watermark", "")
}

// backfill starts a backfill through the source, retrying while the node
// is not the leader yet.
func backfill(t *testing.T, src *Source, tables ...string) []string {
	t.Helper()
	var names []string
	waitFor(t, "backfill started", captureWait, func() bool {
		var err error
		_, names, err = src.StartBackfill(context.Background(), tables)
		if err != nil && !strings.Contains(err.Error(), "not the leader") {
			t.Fatal(err)
		}
		return err == nil
	})
	return names
}

func backfillState(n *testNode, table string) *pb.Backfill {
	for _, bf := range n.fsm.Backfills() {
		if bf.GetTable() == table {
			return bf
		}
	}
	return nil
}

// TestBackfillUnderWrites backfills a table while writers change it: at
// the end, applying the log in order (backfill rows and changes alike)
// gives exactly the table, and every row was backfilled at most once.
func TestBackfillUnderWrites(t *testing.T) {
	e := newMsEnv(t)
	e.watermarkTable()
	e.exec("INSERT INTO dbo.orders SELECT value, CONCAT(N'n', value) FROM GENERATE_SERIES(1, 2000)")
	n := startNode(t, t.TempDir())
	// Writers change rows of a chunk after it was read and before its high
	// watermark: the stream must drop those rows from the chunk.
	src, _ := runSource(t, e.config(Limits{MaxEvents: 150}), n, func(s *Source) {
		s.afterChunkRead = func() { time.Sleep(300 * time.Millisecond) }
	})
	waitStarted(t, n)
	if got := backfill(t, src, "orders"); strings.Join(got, ",") != "dbo.orders" {
		t.Fatalf("names %v", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for w := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ctx.Err() == nil; i++ {
				id := 1 + (i*37+w*701)%2400
				var q string
				switch i % 3 {
				case 0:
					q = "UPDATE dbo.orders SET note = CONCAT(N'u', @p1) WHERE id = @p1"
				case 1:
					q = "DELETE FROM dbo.orders WHERE id = @p1"
				default:
					q = "IF NOT EXISTS (SELECT 1 FROM dbo.orders WHERE id = @p1) INSERT INTO dbo.orders VALUES (@p1, CONCAT(N'i', @p1))"
				}
				if _, err := e.db.ExecContext(ctx, q, id); err != nil && ctx.Err() == nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	waitFor(t, "backfill done", 4*captureWait, func() bool {
		bf := backfillState(n, "dbo.orders")
		return bf != nil && bf.GetState() == pb.BackfillState_BACKFILL_STATE_DONE
	})
	cancel()
	wg.Wait()
	// Let the stream catch up with the writers' last changes.
	want := map[string]string{}
	rows, err := e.db.Query("SELECT id, note FROM dbo.orders")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id int
		var note string
		rows.Scan(&id, &note)
		want[fmt.Sprint(id)] = note
	}
	rows.Close()
	// The capture job copies the writers' last changes a scan later: wait
	// until the log, applied in order, gives the table.
	var got map[string]string
	var backfilled map[string]bool
	replay := func() {
		got, backfilled = map[string]string{}, map[string]bool{}
		for _, ev := range n.events() {
			switch ev.op {
			case pb.Op_OP_BACKFILL:
				if backfilled[ev.values[0]] {
					t.Fatalf("row %s backfilled twice", ev.values[0])
				}
				backfilled[ev.values[0]] = true
				got[ev.values[0]] = ev.values[1]
			case pb.Op_OP_INSERT, pb.Op_OP_UPDATE:
				got[ev.values[0]] = ev.values[1]
			case pb.Op_OP_DELETE:
				delete(got, ev.values[0])
			}
		}
	}
	deadline := time.Now().Add(captureWait)
	for {
		replay()
		if fmt.Sprint(got) == fmt.Sprint(want) {
			break
		}
		if time.Now().After(deadline) {
			var diff []string
			for k, v := range want {
				if g, ok := got[k]; !ok || g != v {
					diff = append(diff, fmt.Sprintf("row %s: log %q (present %v), table %q", k, g, ok, v))
				}
			}
			for k, g := range got {
				if _, ok := want[k]; !ok {
					diff = append(diff, fmt.Sprintf("row %s: log %q, not in the table", k, g))
				}
			}
			t.Fatalf("log and table differ:\n%s", strings.Join(diff, "\n"))
		}
		time.Sleep(200 * time.Millisecond)
	}
	if bf := backfillState(n, "dbo.orders"); bf.GetRows() == 0 || len(backfilled) == 0 {
		t.Fatalf("backfill %+v, %d rows", bf, len(backfilled))
	}
	if a := n.fsm.Source().Anomalies; a != 0 {
		t.Fatalf("%d anomalies", a)
	}
}

// TestBackfillSchemaAndKeys: backfilled rows have the stream's schema (same
// id), composite and typed keys page correctly, and the initial backfill
// queues every captured table with a key.
func TestBackfillSchemaAndKeys(t *testing.T) {
	e := newMsEnv(t)
	e.watermarkTable()
	e.exec(`CREATE TABLE dbo.multi (region char(2), at datetime2(3), u uniqueidentifier, amount decimal(9,2), note varchar(10),
		PRIMARY KEY (region, at, u))`)
	e.enable("dbo", "multi", "")
	e.exec(`INSERT INTO dbo.multi SELECT CASE value % 3 WHEN 0 THEN 'aa' WHEN 1 THEN 'bb' ELSE 'cc' END,
		DATEADD(millisecond, value, '2024-01-01'), NEWID(), value / 4.0, 'x' FROM GENERATE_SERIES(1, 500)`)
	e.exec("INSERT INTO dbo.orders VALUES (1, N'a')")
	e.exec("CREATE TABLE dbo.nokey (v int)")
	e.enable("dbo", "nokey", "")
	cfg := e.config(Limits{MaxEvents: 37})
	cfg.BackfillInitial = true
	n := startNode(t, t.TempDir())
	runSource(t, cfg, n)
	waitStarted(t, n)
	waitFor(t, "backfills done", 4*captureWait, func() bool {
		bfs := n.fsm.Backfills()
		if len(bfs) != 2 {
			return false
		}
		for _, bf := range bfs {
			if bf.GetState() != pb.BackfillState_BACKFILL_STATE_DONE {
				return false
			}
		}
		return true
	})
	e.exec("UPDATE dbo.multi SET note = 'y' WHERE amount = 1.25")
	waitFor(t, "the update", captureWait, func() bool {
		for _, ev := range n.events() {
			if ev.op == pb.Op_OP_UPDATE {
				return true
			}
		}
		return false
	})
	ids := map[pb.Op]map[string]bool{}
	count := 0
	for _, ev := range n.events() {
		if ev.table != "multi" {
			continue
		}
		if ids[ev.op] == nil {
			ids[ev.op] = map[string]bool{}
		}
		ids[ev.op][ev.schema] = true
		if ev.op == pb.Op_OP_BACKFILL {
			count++
		}
	}
	if count != 500 {
		t.Fatalf("%d rows backfilled, want 500", count)
	}
	if len(ids[pb.Op_OP_BACKFILL]) != 1 || fmt.Sprint(ids[pb.Op_OP_BACKFILL]) != fmt.Sprint(ids[pb.Op_OP_UPDATE]) {
		t.Fatalf("schemas of backfill and stream differ: %v", ids)
	}
	if sc, ok := n.fsm.TableSchema("dbo", "multi"); !ok || !sc.GetColumns()[0].GetKey() || sc.GetColumns()[3].GetKey() {
		t.Fatalf("schema of multi %v", sc)
	}
	// A table without a key has no key columns, whatever
	// sp_cdc_help_change_data_capture lists for it.
	e.exec("INSERT INTO dbo.nokey VALUES (5)")
	waitFor(t, "the keyless row", captureWait, func() bool {
		for _, ev := range n.events() {
			if ev.table == "nokey" {
				return true
			}
		}
		return false
	})
	if sc, ok := n.fsm.TableSchema("dbo", "nokey"); !ok || sc.GetColumns()[0].GetKey() {
		t.Fatalf("schema of nokey %v", sc)
	}
	var tables []string
	for _, bf := range n.fsm.Backfills() {
		tables = append(tables, bf.GetTable())
	}
	if strings.Join(tables, ",") != "dbo.multi,dbo.orders" && strings.Join(tables, ",") != "dbo.orders,dbo.multi" {
		t.Fatalf("initial backfill of %v (nokey has no key, the watermark table is not data)", tables)
	}
}

func TestBackfillRefusals(t *testing.T) {
	e := newMsEnv(t)
	n := startNode(t, t.TempDir())
	src, _ := runSource(t, e.config(Limits{}), n)
	waitStarted(t, n)
	_, _, err := src.StartBackfill(context.Background(), []string{"orders"})
	if !errors.Is(err, ErrBackfillTable) || !strings.Contains(err.Error(), "watermark") {
		t.Fatalf("without a watermark table: %v", err)
	}
	e.watermarkTable()
	e.exec("CREATE TABLE dbo.plain (id int PRIMARY KEY)")
	e.exec("CREATE TABLE dbo.fine (id datetime2 PRIMARY KEY)")
	e.enable("dbo", "fine", "")
	for table, want := range map[string]string{"plain": "no capture instance", "fine": "cannot page by", "curntvalv_watermark": "not captured"} {
		if _, _, err := src.StartBackfill(context.Background(), []string{table}); !errors.Is(err, ErrBackfillTable) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", table, err)
		}
	}
	if _, _, err := src.CancelBackfill(context.Background(), []string{"orders"}); !errors.Is(err, ErrNoBackfill) {
		t.Fatalf("cancel without a backfill: %v", err)
	}
}

func TestWindow(t *testing.T) {
	s := &pb.Schema{Id: 1, Columns: []*pb.Column{{Name: "id", Key: true}, {Name: "note"}}}
	row := func(id string) *pb.Row {
		return &pb.Row{Values: []*pb.Value{text(id), text("x")}}
	}
	w := &window{}
	c := &chunk{nonce: "n1", table: "dbo.t"}
	w.begin(c)
	w.observe("dbo.t", s, row("1")) // before the low watermark: ignored
	if w.watermark("low other") != nil || w.watermark("low n1") != nil {
		t.Fatal("low watermark returned a chunk")
	}
	w.observe("dbo.t", s, row("2"), nil)
	w.observe("dbo.other", s, row("3"))
	k := func(id string) string { k, _ := rowKey(s, row(id)); return k }
	w.fill(c, s, []*pb.Row{row("1"), row("2"), row("3")}, []string{k("1"), k("2"), k("3")}, [][]byte{[]byte("3")}, true)
	if got := w.watermark("high n1"); got != c || len(c.events()) != 2 {
		t.Fatalf("chunk %v, events %v", got, c.events())
	}
	// A change without its key gives the chunk up.
	w = &window{}
	c = &chunk{nonce: "n", table: "dbo.t"}
	w.begin(c)
	w.watermark("low n")
	w.observe("dbo.t", s, &pb.Row{Values: []*pb.Value{null(), text("x")}})
	w.fill(c, s, nil, nil, nil, true)
	if w.watermark("high n") != nil || <-c.outcome == "" {
		t.Error("no key: chunk not given up")
	}
	// High before low, rows not read, replaced.
	c = &chunk{nonce: "n", table: "dbo.t"}
	w.begin(c)
	if w.watermark("high n") != nil || <-c.outcome == "" {
		t.Error("high before low")
	}
	c = &chunk{nonce: "n", table: "dbo.t"}
	w.begin(c)
	w.watermark("low n")
	if w.watermark("high n") != nil || <-c.outcome == "" {
		t.Error("not read")
	}
	c = &chunk{nonce: "a", table: "dbo.t"}
	w.begin(c)
	w.begin(&chunk{nonce: "b"})
	if <-c.outcome != "replaced" {
		t.Error("replaced")
	}
}

func TestKeyArgs(t *testing.T) {
	for _, c := range []struct {
		col  column
		text string
		want any
	}{
		{column{typ: "int"}, "-5", int64(-5)},
		{column{typ: "bit"}, "t", true},
		{column{typ: "float"}, "0.1", 0.1},
		{column{typ: "varbinary"}, `\x01ff`, []byte{1, 0xff}},
		{column{typ: "nvarchar"}, "é", "é"},
		{column{typ: "datetimeoffset"}, "2024-01-02 03:04:05.12+00", "2024-01-02 03:04:05.12 +00:00"},
		{column{typ: "uniqueidentifier"}, "6f9619ff-8b86-d011-b42d-00c04fc964ff", "6f9619ff-8b86-d011-b42d-00c04fc964ff"},
	} {
		got, err := keyArg(c.col, []byte(c.text))
		if err != nil || fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("%s %q: %v %v", c.col.typ, c.text, got, err)
		}
	}
	if _, err := keyArg(column{typ: "int"}, []byte("x")); !errors.Is(err, ErrProtocol) {
		t.Fatal("bad int key")
	}
	for c, want := range map[column]bool{
		{typ: "int"}: true, {typ: "xml"}: false, {typ: "datetime2", scale: 7, hasPrec: true}: false,
		{typ: "datetime2", scale: 3, hasPrec: true}: true, {typ: "datetime"}: true,
	} {
		if pageable(c) != want {
			t.Errorf("pageable(%+v) = %v", c, !want)
		}
	}
}
