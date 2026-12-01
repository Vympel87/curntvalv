package mysql

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	gm "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"github.com/Vympel87/curntvalv/internal/fsm"
	"github.com/Vympel87/curntvalv/internal/gtid"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

const (
	uuidA = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	uuidB = "4ab5e5f0-71ca-11e1-9e33-c80aa9429562"
)

type noSchemas struct{}

func (noSchemas) HasSchema(uint64) bool { return false }

func sid(u string) []byte {
	var b []byte
	h := strings.ReplaceAll(u, "-", "")
	for i := 0; i < len(h); i += 2 {
		var x byte
		for _, c := range h[i : i+2] {
			x <<= 4
			switch {
			case c >= '0' && c <= '9':
				x |= byte(c - '0')
			default:
				x |= byte(c-'a') + 10
			}
		}
		b = append(b, x)
	}
	return b
}

// Synthetic binlog events.
func gtidEv(u string, n int64) *replication.BinlogEvent {
	return &replication.BinlogEvent{Header: &replication.EventHeader{Timestamp: 1700000000},
		Event: &replication.GTIDEvent{SID: sid(u), GNO: n, OriginalCommitTimestamp: 1700000000123456}}
}

func query(q string) *replication.BinlogEvent {
	return &replication.BinlogEvent{Header: &replication.EventHeader{}, Event: &replication.QueryEvent{Query: []byte(q), Schema: []byte("shop")}}
}

func xid() *replication.BinlogEvent {
	return &replication.BinlogEvent{Header: &replication.EventHeader{}, Event: &replication.XIDEvent{XID: 1}}
}

func ordersMap(id uint64, db string) *replication.TableMapEvent {
	return &replication.TableMapEvent{TableID: id, Schema: []byte(db), Table: []byte("orders"), ColumnCount: 2,
		ColumnType: []byte{gm.MYSQL_TYPE_LONG, gm.MYSQL_TYPE_VARCHAR}, ColumnMeta: []uint16{0, 400},
		ColumnName: [][]byte{[]byte("id"), []byte("note")}, PrimaryKey: []uint64{0},
		DefaultCharset: []uint64{255}}
}

func tableMap(tm *replication.TableMapEvent) *replication.BinlogEvent {
	return &replication.BinlogEvent{Header: &replication.EventHeader{EventType: replication.TABLE_MAP_EVENT}, Event: tm}
}

func rowsEv(et replication.EventType, tableID uint64, rows ...[]any) *replication.BinlogEvent {
	return &replication.BinlogEvent{Header: &replication.EventHeader{EventType: et},
		Event: &replication.RowsEvent{TableID: tableID, Rows: rows}}
}

func insert(id int32, note string) *replication.BinlogEvent {
	return rowsEv(replication.WRITE_ROWS_EVENTv2, 7, []any{id, note})
}

func newTestDecoder(t *testing.T, limits Limits, pos fsm.SourceState) *decoder {
	t.Helper()
	f, err := NewFilter([]string{"shop"})
	if err != nil {
		t.Fatal(err)
	}
	if pos.GTIDSet == "" && !pos.MySQL {
		pos = fsm.SourceState{MySQL: true, CommitLSN: 1, EndLSN: 1, GTIDSet: uuidA + ":1-10"}
	}
	d, err := newDecoder(noSchemas{}, limits, f, nil, pos)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func feed(t *testing.T, d *decoder, evs ...*replication.BinlogEvent) []*pb.TxBatch {
	t.Helper()
	var out []*pb.TxBatch
	for _, ev := range evs {
		bs, err := d.handle(ev)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, bs...)
	}
	return out
}

func TestDecoderTransactions(t *testing.T) {
	d := newTestDecoder(t, Limits{}, fsm.SourceState{})
	bs := feed(t, d,
		gtidEv(uuidA, 11), query("BEGIN"), tableMap(ordersMap(7, "shop")), insert(1, "a"), insert(2, "b"), xid(),
		// Another database: not captured, stored later as a position.
		gtidEv(uuidA, 12), query("BEGIN"), tableMap(ordersMap(8, "other")), rowsEv(replication.WRITE_ROWS_EVENTv2, 8, []any{int32(1), "x"}), xid(),
		gtidEv(uuidA, 13), query("BEGIN"), tableMap(ordersMap(7, "shop")),
		rowsEv(replication.UPDATE_ROWS_EVENTv2, 7, []any{int32(1), "a"}, []any{int32(1), "c"}),
		rowsEv(replication.DELETE_ROWS_EVENTv2, 7, []any{int32(2), "b"}), query("COMMIT"),
		gtidEv(uuidA, 14), query("TRUNCATE TABLE `shop`.`orders`"),
		gtidEv(uuidA, 15), query("ALTER TABLE orders ADD COLUMN x int"),
	)
	if len(bs) != 3 {
		t.Fatalf("%d batches: %v", len(bs), bs)
	}
	ops := func(b *pb.TxBatch) (s []pb.Op) {
		for _, e := range b.GetEvents() {
			s = append(s, e.GetOp())
		}
		return s
	}
	b := bs[0]
	if b.GetCommitLsn() != 2 || b.GetGtid() != uuidA+":11" || !b.GetFinal() || len(b.GetEvents()) != 2 ||
		len(b.GetSchemas()) != 1 || b.GetCommitTimeUs() != 1700000000123456 || b.GtidSet != nil {
		t.Fatalf("batch 0: %v", b)
	}
	if got := ops(bs[1]); bs[1].GetCommitLsn() != 3 || len(got) != 2 || got[0] != pb.Op_OP_UPDATE || got[1] != pb.Op_OP_DELETE ||
		string(bs[1].GetEvents()[0].GetBefore().GetValues()[1].GetData()) != "a" || len(bs[1].GetSchemas()) != 0 {
		t.Fatalf("batch 1: %v", bs[1])
	}
	if got := ops(bs[2]); bs[2].GetCommitLsn() != 4 || bs[2].GetGtid() != uuidA+":14" || len(got) != 1 || got[0] != pb.Op_OP_TRUNCATE {
		t.Fatalf("batch 2: %v", bs[2])
	}
	// 12 and 15 had nothing captured.
	p := d.takePosition()
	if p == nil || p.GetCommitLsn() != 5 || p.GetGtidSet() != uuidA+":1-15" || !p.GetFinal() || p.GetGtid() != "" {
		t.Fatalf("position: %v", p)
	}
	if d.takePosition() != nil {
		t.Fatal("second position without new transactions")
	}
}

func TestDecoderSplitsAndResumes(t *testing.T) {
	d := newTestDecoder(t, Limits{MaxEvents: 2}, fsm.SourceState{})
	evs := []*replication.BinlogEvent{gtidEv(uuidA, 11), query("BEGIN"), tableMap(ordersMap(7, "shop"))}
	for i := range 5 {
		evs = append(evs, insert(int32(i), "r"))
	}
	evs = append(evs, xid())
	bs := feed(t, d, evs...)
	if len(bs) != 3 {
		t.Fatalf("%d batches", len(bs))
	}
	for i, b := range bs {
		if b.GetCommitLsn() != 2 || b.GetFirstSeq() != uint32(2*i) || b.GetFinal() != (i == 2) || b.GetGtid() != uuidA+":11" {
			t.Fatalf("batch %d: %v", i, b)
		}
	}

	// The first two batches were stored: a new session resends the whole
	// transaction (after an empty one) and continues at event 4.
	pos := fsm.SourceState{MySQL: true, CommitLSN: 1, EndLSN: 1, GTIDSet: uuidA + ":1-10",
		PartialLSN: 2, PartialNextSeq: 4, PartialGTID: uuidA + ":11"}
	d = newTestDecoder(t, Limits{MaxEvents: 2}, pos)
	empty := []*replication.BinlogEvent{gtidEv(uuidB, 1), query("BEGIN"), xid()}
	bs = feed(t, d, append(empty, evs...)...)
	if len(bs) != 1 || bs[0].GetCommitLsn() != 2 || bs[0].GetFirstSeq() != 4 || !bs[0].GetFinal() || len(bs[0].GetEvents()) != 1 {
		t.Fatalf("resumed: %v", bs)
	}
	if d.partialGTID != "" {
		t.Fatal("partial not cleared")
	}
	// Then numbering continues after the partial transaction's number.
	bs = feed(t, d, gtidEv(uuidA, 12), query("BEGIN"), insert(9, "z"), xid())
	if len(bs) != 1 || bs[0].GetCommitLsn() != 3 {
		t.Fatalf("next: %v", bs)
	}

	// Another transaction with changes first: the partial one is lost.
	d = newTestDecoder(t, Limits{MaxEvents: 2}, pos)
	feed(t, d, tableMap(ordersMap(7, "shop")), gtidEv(uuidA, 12), query("BEGIN"))
	if _, err := d.handle(insert(1, "x")); !errors.Is(err, ErrPartialLost) {
		t.Fatalf("err %v, want ErrPartialLost", err)
	}
	// The partial transaction resent with fewer changes than stored.
	d = newTestDecoder(t, Limits{MaxEvents: 2}, pos)
	feed(t, d, gtidEv(uuidA, 11), query("BEGIN"), tableMap(ordersMap(7, "shop")), insert(1, "x"))
	if _, err := d.handle(xid()); !errors.Is(err, ErrPartialLost) {
		t.Fatalf("err %v, want ErrPartialLost", err)
	}
	// No position while the partial transaction is open.
	d = newTestDecoder(t, Limits{}, pos)
	feed(t, d, empty...)
	if d.takePosition() != nil {
		t.Fatal("position while partial")
	}
}

func TestDecoderSkipsStored(t *testing.T) {
	d := newTestDecoder(t, Limits{}, fsm.SourceState{})
	bs := feed(t, d, gtidEv(uuidA, 5), query("BEGIN"), tableMap(ordersMap(7, "shop")), insert(1, "a"), xid())
	if len(bs) != 0 || d.takePosition() != nil {
		t.Fatalf("stored transaction again: %v", bs)
	}
}

func TestDecoderStart(t *testing.T) {
	d, err := newDecoder(noSchemas{}, Limits{}, &Filter{patterns: []string{"shop.*"}}, nil, fsm.SourceState{})
	if err != nil {
		t.Fatal(err)
	}
	p := d.startAt(gtid.Pos{})
	if p == nil || p.GtidSet == nil || p.GetGtidSet() != "" || p.GetCommitLsn() != 1 {
		t.Fatalf("start at empty set: %v", p)
	}
	bs := feed(t, d, gtidEv(uuidA, 1), query("BEGIN"), tableMap(ordersMap(7, "shop")), insert(1, "a"), xid())
	if len(bs) != 1 || bs[0].GetCommitLsn() != 2 {
		t.Fatalf("%v", bs)
	}
}

func TestDecoderTruncateLookup(t *testing.T) {
	f, _ := NewFilter([]string{"shop"})
	stored := &pb.Schema{Id: 42, Namespace: "shop", Name: "items"}
	var asked string
	lookup := func(db, name string) *pb.Schema {
		asked = db + "." + name
		if name == "items" {
			return stored
		}
		return nil
	}
	d, err := newDecoder(noSchemas{}, Limits{}, f, lookup, fsm.SourceState{MySQL: true, GTIDSet: uuidA + ":1-10", CommitLSN: 1})
	if err != nil {
		t.Fatal(err)
	}
	bs := feed(t, d, gtidEv(uuidA, 11), query("truncate items"), gtidEv(uuidA, 12), query("TRUNCATE nothing_known"),
		gtidEv(uuidA, 13), query("TRUNCATE other.items"))
	if len(bs) != 1 || bs[0].GetEvents()[0].GetSchemaId() != 42 || asked != "shop.nothing_known" {
		t.Fatalf("%v (asked %s)", bs, asked)
	}
}

func TestDecoderErrors(t *testing.T) {
	cases := map[string][]*replication.BinlogEvent{
		"rows outside a transaction": {tableMap(ordersMap(7, "shop")), insert(1, "a")},
		"BEGIN without GTID":         {query("BEGIN")},
		"GTID in a transaction":      {gtidEv(uuidA, 11), gtidEv(uuidA, 12)},
		"commit outside":             {xid()},
		"empty MariaDB GTID":         {{Header: &replication.EventHeader{}, Event: &replication.MariadbGTIDEvent{}}},
		"odd update":                 {gtidEv(uuidA, 11), tableMap(ordersMap(7, "shop")), rowsEv(replication.UPDATE_ROWS_EVENTv2, 7, []any{int32(1), "a"})},
		"no column names": {tableMap(&replication.TableMapEvent{TableID: 1, Schema: []byte("shop"), Table: []byte("t"), ColumnCount: 1,
			ColumnType: []byte{gm.MYSQL_TYPE_LONG}, ColumnMeta: []uint16{0}})},
		"row width": {gtidEv(uuidA, 11), tableMap(ordersMap(7, "shop")), rowsEv(replication.WRITE_ROWS_EVENTv2, 7, []any{int32(1)})},
	}
	for name, evs := range cases {
		d := newTestDecoder(t, Limits{}, fsm.SourceState{})
		var err error
		for _, ev := range evs {
			if _, err = d.handle(ev); err != nil {
				break
			}
		}
		if err == nil || !(errors.Is(err, ErrProtocol) || errors.Is(err, ErrConfig)) {
			t.Errorf("%s: err %v", name, err)
		}
	}
}

func TestValues(t *testing.T) {
	cases := []struct {
		c    column
		in   any
		want string // "<null>" for NULL
	}{
		{column{realType: gm.MYSQL_TYPE_ENUM, enum: []string{"a", "b"}}, int64(2), "b"},
		{column{realType: gm.MYSQL_TYPE_ENUM, enum: []string{"a", "b"}}, int64(0), ""},
		{column{realType: gm.MYSQL_TYPE_SET, set: []string{"a", "b", "c"}}, int64(5), "a,c"},
		{column{realType: gm.MYSQL_TYPE_SET, set: []string{"a"}}, int64(0), ""},
		{column{realType: gm.MYSQL_TYPE_BIT, bits: 4}, int64(5), "0101"},
		{column{realType: gm.MYSQL_TYPE_DATE}, "0000-00-00", "<null>"},
		{column{realType: gm.MYSQL_TYPE_DATE}, "2024-00-10", "<null>"},
		{column{realType: gm.MYSQL_TYPE_DATETIME2}, "0000-00-00 00:00:00", "<null>"},
		{column{realType: gm.MYSQL_TYPE_TIMESTAMP2}, "2024-01-02 03:04:05", "2024-01-02 03:04:05+00"},
		{column{realType: gm.MYSQL_TYPE_JSON}, []byte{}, "null"},
		{column{realType: gm.MYSQL_TYPE_FLOAT}, float32(0.1), "0.1"},
		{column{realType: gm.MYSQL_TYPE_LONGLONG, unsigned: true}, uint64(18446744073709551615), "18446744073709551615"},
		{column{realType: gm.MYSQL_TYPE_VARCHAR, latin1: true}, "caf\xe9", "café"},
		{column{realType: gm.MYSQL_TYPE_VARCHAR, binary: true}, "\x00\x01", `\x0001`},
		{column{realType: gm.MYSQL_TYPE_BLOB}, []byte("text"), "text"},
		{column{realType: gm.MYSQL_TYPE_LONG}, nil, "<null>"},
	}
	for i, c := range cases {
		v, err := c.c.value(c.in)
		if err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		got := string(v.GetData())
		if v.GetKind() == pb.ValueKind_VALUE_KIND_NULL {
			got = "<null>"
		}
		if got != c.want {
			t.Errorf("case %d: got %q, want %q", i, got, c.want)
		}
	}
	if _, err := (column{realType: gm.MYSQL_TYPE_JSON}).value(&replication.JsonDiff{}); !errors.Is(err, ErrConfig) {
		t.Errorf("partial JSON: %v", err)
	}
	if _, err := (column{realType: gm.MYSQL_TYPE_LONG}).value(struct{}{}); !errors.Is(err, ErrProtocol) {
		t.Errorf("unknown value: %v", err)
	}
}

func TestCheckPosition(t *testing.T) {
	srv := server{flavor: gtid.MySQL, uuid: uuidA, executed: gtid.MustParsePos(uuidA + ":1-100"), purged: gtid.MustParsePos(uuidA + ":1-50")}
	ok := []fsm.SourceState{
		{MySQL: true, GTIDSet: uuidA + ":1-60"},
		{MySQL: true, GTIDSet: uuidA + ":1-100"},
		{MySQL: true, GTIDSet: uuidA + ":1-60", PartialGTID: uuidA + ":61"},
	}
	for _, p := range ok {
		if err := checkPosition(p, srv); err != nil {
			t.Errorf("%+v: %v", p, err)
		}
	}
	bad := []struct {
		pos  fsm.SourceState
		want error
	}{
		{fsm.SourceState{MySQL: true, GTIDSet: uuidA + ":1-40"}, ErrBinlogLost},
		{fsm.SourceState{MySQL: true, GTIDSet: uuidA + ":1-30:45-60"}, ErrBinlogLost},
		{fsm.SourceState{MySQL: true, GTIDSet: uuidA + ":1-101"}, ErrDiverged},
		{fsm.SourceState{MySQL: true, GTIDSet: uuidA + ":1-60," + uuidB + ":1"}, ErrDiverged},
		{fsm.SourceState{MySQL: true, GTIDSet: uuidA + ":1-30:32-60", PartialGTID: uuidA + ":31"}, ErrBinlogLost},
	}
	for _, b := range bad {
		if err := checkPosition(b.pos, srv); !errors.Is(err, b.want) {
			t.Errorf("%+v: err %v, want %v", b.pos, err, b.want)
		}
	}
}

func TestFilterAndURL(t *testing.T) {
	f, err := NewFilter([]string{"shop", "crm.cust*", " "})
	if err != nil {
		t.Fatal(err)
	}
	for in, want := range map[string]bool{"shop.orders": true, "crm.customers": true, "crm.orders": false,
		"mysql.user": false, "other.x": false} {
		db, table, _ := strings.Cut(in, ".")
		if f.Match(db, table) != want {
			t.Errorf("Match(%s) = %v", in, !want)
		}
	}
	if _, err := NewFilter(nil); err == nil {
		t.Error("empty filter accepted")
	}
	if _, err := NewFilter([]string{"a.[b"}); err == nil {
		t.Error("bad pattern accepted")
	}

	c, err := parseURL("mysql://repl:s%40cret@db.example:3307/shop?tls=true")
	if err != nil || c.addr != "db.example:3307" || c.user != "repl" || c.password != "s@cret" || c.db != "shop" ||
		c.tls == nil || c.tls.ServerName != "db.example" {
		t.Fatalf("%+v, %v", c, err)
	}
	if c, err := parseURL("mysql://u@h"); err != nil || c.port != 3306 || c.tls != nil {
		t.Fatalf("%+v, %v", c, err)
	}
	for _, bad := range []string{"postgres://h/db", "mysql:///db", "mysql://h:0/", "mysql://h/?tls=maybe"} {
		if _, err := parseURL(bad); !errors.Is(err, ErrConfig) {
			t.Errorf("parseURL(%q): %v", bad, err)
		}
	}
	if r := Redact("mysql://u:secret@h/db"); strings.Contains(r, "secret") {
		t.Errorf("Redact: %s", r)
	}
	if _, err := New(Config{URL: "mysql://u@h"}, nil, nil); !errors.Is(err, ErrConfig) {
		t.Errorf("no tables: %v", err)
	}
}

func TestSplitName(t *testing.T) {
	cases := map[string][2]string{
		"orders":        {"shop", "orders"},
		"other.orders":  {"other", "orders"},
		"`a.b`":         {"shop", "a.b"},
		"`x``y`.`t`":    {"x`y", "t"},
		"`db`.`we.ird`": {"db", "we.ird"},
	}
	for in, want := range cases {
		db, name := splitName(in, "shop")
		if db != want[0] || name != want[1] {
			t.Errorf("splitName(%q) = %q, %q", in, db, name)
		}
	}
	for _, q := range []string{"TRUNCATE t", "truncate table `a`.`b`;", " TRUNCATE TABLE x.y "} {
		if !truncateRe.MatchString(q) {
			t.Errorf("%q not matched", q)
		}
	}
	for _, q := range []string{"TRUNCATE t, u", "SELECT 1"} {
		if truncateRe.MatchString(q) {
			t.Errorf("%q matched", q)
		}
	}
}

func wmMap(id uint64) *replication.TableMapEvent {
	return &replication.TableMapEvent{TableID: id, Schema: []byte("shop"), Table: []byte("curntvalv_watermark"), ColumnCount: 2,
		ColumnType: []byte{gm.MYSQL_TYPE_TINY, gm.MYSQL_TYPE_VARCHAR}, ColumnMeta: []uint16{0, 256},
		ColumnName: [][]byte{[]byte("id"), []byte("mark")}, PrimaryKey: []uint64{0}}
}

func mark(et replication.EventType, m string) *replication.BinlogEvent {
	if et == replication.UPDATE_ROWS_EVENTv2 {
		return rowsEv(et, 9, []any{uint8(1), "old"}, []any{uint8(1), m})
	}
	return rowsEv(et, 9, []any{uint8(1), m})
}

func TestDecoderWatermarks(t *testing.T) {
	d := newTestDecoder(t, Limits{}, fsm.SourceState{})
	d.wm, d.bf = "shop.curntvalv_watermark", &window{}
	feed(t, d, tableMap(ordersMap(7, "shop")))
	sc := d.tables[7].schema
	k := func(id string) string {
		k, _ := rowKey(sc, &pb.Row{Values: []*pb.Value{text(id), text("x")}})
		return k
	}
	c := &chunk{nonce: "n1", table: "shop.orders", id: 3}
	d.bf.begin(c)
	bs := feed(t, d,
		gtidEv(uuidA, 11), query("BEGIN"), tableMap(wmMap(9)), mark(replication.WRITE_ROWS_EVENTv2, "low n1"), xid(),
		gtidEv(uuidA, 12), query("BEGIN"), rowsEv(replication.UPDATE_ROWS_EVENTv2, 7, []any{int32(2), "a"}, []any{int32(2), "b"}), xid())
	d.bf.fill(c, sc, []*pb.Row{{Values: []*pb.Value{text("1"), text("x")}}, {Values: []*pb.Value{text("2"), text("x")}}},
		[]string{k("1"), k("2")}, [][]byte{[]byte("2")}, true)
	bs = append(bs, feed(t, d, gtidEv(uuidA, 13), query("BEGIN"), mark(replication.UPDATE_ROWS_EVENTv2, "high n1"), xid())...)
	if <-c.outcome != "" {
		t.Fatal("chunk given up")
	}
	// The update of row 2, then the chunk without row 2, at the high
	// watermark's transaction; the watermark table itself is not captured.
	if len(bs) != 2 || bs[0].GetGtid() != uuidA+":12" {
		t.Fatalf("%v", bs)
	}
	b := bs[1]
	if b.GetGtid() != uuidA+":13" || len(b.GetEvents()) != 1 || b.GetEvents()[0].GetOp() != pb.Op_OP_BACKFILL ||
		string(b.GetEvents()[0].GetAfter().GetValues()[0].GetData()) != "1" || !b.GetFinal() ||
		b.GetBackfill().GetId() != 3 || !b.GetBackfill().GetDone() || string(b.GetBackfill().GetLastKey()[0]) != "2" {
		t.Fatalf("chunk batch %v", b)
	}

	// Every row changed: the batch still stores the progress.
	c = &chunk{nonce: "n2", table: "shop.orders", id: 3}
	d.bf.begin(c)
	feed(t, d, gtidEv(uuidA, 14), query("BEGIN"), mark(replication.UPDATE_ROWS_EVENTv2, "low n2"), xid(),
		gtidEv(uuidA, 15), query("BEGIN"), rowsEv(replication.DELETE_ROWS_EVENTv2, 7, []any{int32(1), "x"}), xid())
	d.bf.fill(c, sc, []*pb.Row{{Values: []*pb.Value{text("1"), text("x")}}}, []string{k("1")}, [][]byte{[]byte("1")}, false)
	bs = feed(t, d, gtidEv(uuidA, 16), query("BEGIN"), mark(replication.UPDATE_ROWS_EVENTv2, "high n2"), xid())
	if <-c.outcome != "" || len(bs) != 1 || len(bs[0].GetEvents()) != 0 || bs[0].GetBackfill() == nil || !bs[0].GetFinal() {
		t.Fatalf("empty chunk: %v", bs)
	}

	// DDL inside the window gives the chunk up.
	c = &chunk{nonce: "n3", table: "shop.orders", id: 3}
	d.bf.begin(c)
	feed(t, d, gtidEv(uuidA, 17), query("BEGIN"), mark(replication.UPDATE_ROWS_EVENTv2, "low n3"), xid(),
		gtidEv(uuidA, 18), query("CREATE TABLE x (a int)"))
	d.bf.fill(c, sc, nil, nil, nil, true)
	feed(t, d, gtidEv(uuidA, 19), query("BEGIN"), mark(replication.UPDATE_ROWS_EVENTv2, "high n3"), xid())
	if why := <-c.outcome; why == "" {
		t.Fatal("chunk kept despite DDL")
	}
}

func TestResetSet(t *testing.T) {
	const uuidC = "5ab5e5f0-71ca-11e1-9e33-c80aa9429562"
	cases := []struct{ stored, executed, purged, want string }{
		// Purged before read: skip only what is gone.
		{uuidA + ":1-40", uuidA + ":1-100", uuidA + ":1-50", uuidA + ":1-50"},
		// A replica that lacks stored transactions: forget them.
		{uuidA + ":1-60," + uuidC + ":1-3", uuidA + ":1-55," + uuidB + ":1-2", "", uuidA + ":1-55"},
		// Both.
		{uuidA + ":1-10:20-30", uuidA + ":1-25", uuidA + ":1-15", uuidA + ":1-15:20-25"},
		{"", uuidA + ":1-5", "", ""},
	}
	for _, c := range cases {
		srv := server{flavor: gtid.MySQL, executed: gtid.MustParsePos(c.executed), purged: gtid.MustParsePos(c.purged)}
		got := resetSet(gtid.MustParsePos(c.stored), srv)
		if got.String() != c.want {
			t.Errorf("resetSet(%s; executed %s, purged %s) = %s, want %s", c.stored, c.executed, c.purged, got, c.want)
		}
		// The new position always passes the session's checks.
		if err := checkPosition(fsm.SourceState{MySQL: true, GTIDSet: got.String()}, srv); err != nil {
			t.Errorf("%s: %v", got, err)
		}
	}
	for _, err := range []error{ErrBinlogLost, ErrDiverged, fmt.Errorf("x: %w", ErrPartialLost)} {
		if !resettable(err) {
			t.Errorf("%v not resettable", err)
		}
	}
	for _, err := range []error{ErrConfig, ErrProtocol, ErrPostgresPosition, nil} {
		if resettable(err) {
			t.Errorf("%v resettable", err)
		}
	}
}

func TestMariaDBPositionChecks(t *testing.T) {
	srv := server{flavor: gtid.MariaDB, executed: gtid.MustParsePos("0-1-100,1-2-50"), purged: gtid.MustParsePos("0-1-40")}
	ok := []fsm.SourceState{
		{MySQL: true, GTIDSet: "0-1-60,1-2-50"},
		{MySQL: true, GTIDSet: "0-1-40"},
		{MySQL: true, GTIDSet: "0-3-100,1-2-1"}, // another server in domain 0
		{MySQL: true, GTIDSet: "0-1-40", PartialGTID: "0-1-41"},
	}
	for _, p := range ok {
		if err := checkPosition(p, srv); err != nil {
			t.Errorf("%+v: %v", p, err)
		}
	}
	bad := []struct {
		pos  fsm.SourceState
		want error
	}{
		{fsm.SourceState{MySQL: true, GTIDSet: "0-1-39"}, ErrBinlogLost},
		{fsm.SourceState{MySQL: true, GTIDSet: "1-2-5"}, ErrBinlogLost}, // never saw domain 0
		{fsm.SourceState{MySQL: true, GTIDSet: "0-1-101"}, ErrDiverged},
		{fsm.SourceState{MySQL: true, GTIDSet: "0-1-50,2-1-1"}, ErrDiverged},
		{fsm.SourceState{MySQL: true, GTIDSet: uuidA + ":1-5"}, ErrDiverged}, // a MySQL position
		{fsm.SourceState{MySQL: true, GTIDSet: "0-1-39", PartialGTID: "0-1-40"}, ErrBinlogLost},
	}
	for _, b := range bad {
		if err := checkPosition(b.pos, srv); !errors.Is(err, b.want) {
			t.Errorf("%+v: err %v, want %v", b.pos, err, b.want)
		}
	}
	// And a MariaDB position on a MySQL server.
	my := server{flavor: gtid.MySQL, executed: gtid.MustParsePos(uuidA + ":1-5")}
	if err := checkPosition(fsm.SourceState{MySQL: true, GTIDSet: "0-1-1"}, my); !errors.Is(err, ErrDiverged) {
		t.Errorf("MariaDB position on MySQL: %v", err)
	}

	cases := []struct{ stored, want string }{
		{"0-1-60,1-2-50", "0-1-60,1-2-50"},
		{"0-1-20", "0-1-40"},                       // purged: skip what is gone
		{"0-1-120,1-2-10,5-1-3", "0-1-100,1-2-10"}, // lacks: clip, forget domain 5
		{"", "0-1-40"},
		{uuidA + ":1-5", "0-1-40"}, // another flavor: start over
	}
	for _, c := range cases {
		got := resetSet(gtid.MustParsePos(c.stored), srv)
		if got.String() != c.want {
			t.Errorf("resetSet(%s) = %s, want %s", c.stored, got, c.want)
		}
		if err := checkPosition(fsm.SourceState{MySQL: true, GTIDSet: got.String()}, srv); err != nil {
			t.Errorf("reset to %s: %v", got, err)
		}
	}
}

func mariaGTIDEv(g string) *replication.BinlogEvent {
	x, _ := gm.ParseMariadbGTID(g)
	return &replication.BinlogEvent{Header: &replication.EventHeader{Timestamp: 1700000000},
		Event: &replication.MariadbGTIDEvent{GTID: *x}}
}

func mariaStandalone(g string) *replication.BinlogEvent {
	ev := mariaGTIDEv(g)
	ev.Event.(*replication.MariadbGTIDEvent).Flags = replication.BINLOG_MARIADB_FL_STANDALONE
	return ev
}

func TestDecoderMariaDB(t *testing.T) {
	d := newTestDecoder(t, Limits{MaxEvents: 2}, fsm.SourceState{MySQL: true, CommitLSN: 1, GTIDSet: "0-1-10"})
	bs := feed(t, d,
		mariaGTIDEv("0-1-11"), tableMap(ordersMap(7, "shop")), insert(1, "a"), insert(2, "b"), insert(3, "c"), xid(),
		mariaStandalone("0-1-12"), query("ALTER TABLE orders ADD x int"),
		mariaStandalone("0-1-13"), query("TRUNCATE orders"),
		mariaGTIDEv("0-1-5"), tableMap(ordersMap(7, "shop")), insert(9, "old"), xid(), // stored already
	)
	if len(bs) != 3 || bs[0].GetGtid() != "0-1-11" || bs[0].GetFinal() || !bs[1].GetFinal() ||
		bs[2].GetGtid() != "0-1-13" || bs[2].GetEvents()[0].GetOp() != pb.Op_OP_TRUNCATE {
		t.Fatalf("%v", bs)
	}
	if bs[0].GetCommitTimeUs() != 1700000000_000000 {
		t.Fatalf("commit time %d", bs[0].GetCommitTimeUs())
	}
	if p := d.takePosition(); p == nil || p.GetGtidSet() != "0-1-13" {
		t.Fatalf("position %v", p)
	}
	// A MySQL GTID in a MariaDB stream.
	if _, err := d.handle(gtidEv(uuidA, 1)); !errors.Is(err, ErrDiverged) {
		t.Fatalf("mixed flavors: %v", err)
	}
	// Resuming a split MariaDB transaction.
	pos := fsm.SourceState{MySQL: true, CommitLSN: 1, GTIDSet: "0-1-10", PartialLSN: 2, PartialNextSeq: 2, PartialGTID: "0-1-11"}
	d = newTestDecoder(t, Limits{MaxEvents: 2}, pos)
	bs = feed(t, d, mariaGTIDEv("0-1-11"), tableMap(ordersMap(7, "shop")), insert(1, "a"), insert(2, "b"), insert(3, "c"), xid())
	if len(bs) != 1 || bs[0].GetCommitLsn() != 2 || bs[0].GetFirstSeq() != 2 || !bs[0].GetFinal() {
		t.Fatalf("resumed %v", bs)
	}
}
