package mssql

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Vympel87/curntvalv/internal/gtid"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

func TestFilterAndURL(t *testing.T) {
	f, err := NewFilter([]string{" dbo.Orders ", "sales", ""})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]bool{"dbo.orders": true, "DBO.ORDERS": true, "dbo.other": false, "sales.x": true, "hr.sales": false} {
		s, tb, _ := strings.Cut(name, ".")
		if f.Match(s, tb) != want {
			t.Errorf("Match(%s) = %v", name, !want)
		}
	}
	if all, _ := NewFilter(nil); !all.Match("any", "thing") || all.String() != "*.*" {
		t.Fatal("empty filter")
	}
	if _, err := NewFilter([]string{"dbo.[x"}); !errors.Is(err, ErrConfig) {
		t.Fatalf("bad pattern: %v", err)
	}
	if db, err := checkURL("sqlserver://u:p@h:1433?database=shop"); err != nil || db != "shop" {
		t.Fatalf("checkURL: %q %v", db, err)
	}
	for _, bad := range []string{"mysql://h/db", "sqlserver://h:1433", "sqlserver://?database=x", "::"} {
		if _, err := checkURL(bad); !errors.Is(err, ErrConfig) {
			t.Errorf("checkURL(%q): %v", bad, err)
		}
	}
	if r := Redact("sqlserver://u:secret@h?database=d&password=also"); strings.Contains(r, "secret") || strings.Contains(r, "also") {
		t.Fatalf("Redact: %s", r)
	}
	if _, err := New(Config{URL: "sqlserver://h"}, nil, nil); !errors.Is(err, ErrConfig) {
		t.Fatalf("New without a database: %v", err)
	}
}

func TestValues(t *testing.T) {
	at := time.Date(2024, 1, 2, 3, 4, 5, 123456789, time.UTC)
	cases := []struct {
		c    column
		v    any
		want string
	}{
		{column{typ: "bit"}, true, "t"},
		{column{typ: "bit"}, false, "f"},
		{column{typ: "int"}, int64(-7), "-7"},
		{column{typ: "real"}, float64(float32(1.1)), "1.1"},
		{column{typ: "float"}, 0.1, "0.1"},
		{column{typ: "decimal"}, []byte("12.340"), "12.340"},
		{column{typ: "nvarchar"}, "日本", "日本"},
		{column{typ: "varbinary"}, []byte{1, 0xab}, `\x01ab`},
		{column{typ: "uniqueidentifier"}, []byte{0xff, 0x19, 0x96, 0x6f, 0x86, 0x8b, 0x11, 0xd0, 0xb4, 0x2d, 0, 0xc0, 0x4f, 0xc9, 0x64, 0xff},
			"6f9619ff-8b86-d011-b42d-00c04fc964ff"},
		{column{typ: "date"}, at, "2024-01-02"},
		{column{typ: "time"}, at, "03:04:05.123456"},
		{column{typ: "datetime2"}, at, "2024-01-02 03:04:05.123456"},
		{column{typ: "datetimeoffset"}, at.In(time.FixedZone("", 2*3600)), "2024-01-02 03:04:05.123456+00"},
		{column{typ: "int"}, nil, "<null>"},
	}
	for _, c := range cases {
		v, err := c.c.value(c.v)
		if err != nil {
			t.Fatalf("%s %v: %v", c.c.typ, c.v, err)
		}
		got := string(v.GetData())
		if v.GetKind() == pb.ValueKind_VALUE_KIND_NULL {
			got = "<null>"
		}
		if got != c.want {
			t.Errorf("%s %v: %q, want %q", c.c.typ, c.v, got, c.want)
		}
	}
	if _, err := (column{typ: "uniqueidentifier"}).value([]byte{1}); !errors.Is(err, ErrProtocol) {
		t.Fatal("short uniqueidentifier")
	}
	if _, err := (column{typ: "int"}).value(struct{}{}); !errors.Is(err, ErrProtocol) {
		t.Fatal("unknown Go type")
	}
	for c, want := range map[column]string{
		{typ: "nvarchar", length: 1073741822, hasLen: true}: "nvarchar(max)",
		{typ: "varchar", length: 8000, hasLen: true}:        "varchar(8000)",
		{typ: "decimal", prec: 10, scale: 2, hasPrec: true}: "decimal(10,2)",
		{typ: "datetime2", scale: 7, hasPrec: true}:         "datetime2",
		{typ: "time", scale: 3, hasPrec: true}:              "time(3)",
		{typ: "geography"}:                                  "geography",
	} {
		if got := c.ddl(); got != want {
			t.Errorf("ddl %+v = %q, want %q", c, got, want)
		}
	}
	if oid, mod := (column{typ: "money"}).pgType(); oid != oidNumeric || mod != numericMod(19, 4) {
		t.Fatal("money")
	}
	if oid, _ := (column{typ: "hierarchyid"}).pgType(); oid != oidBytea {
		t.Fatal("CLR types are bytea")
	}
}

func lsn(t *testing.T, s string) gtid.LSN {
	t.Helper()
	l, err := gtid.ParseLSN(s)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestPickAndOrder(t *testing.T) {
	old := instance{name: "dbo_orders", schema: "dbo", table: "orders", start: lsn(t, "0x00000010000000000001")}
	v2 := instance{name: "dbo_orders_v2", schema: "dbo", table: "orders", start: lsn(t, "0x00000020000000000001")}
	other := instance{name: "dbo_other", schema: "dbo", table: "other", start: lsn(t, "0x00000030000000000001")}
	all := []instance{v2, old, other}
	f, _ := NewFilter(nil)
	names := func(ins []instance) string {
		var out []string
		for _, in := range ins {
			out = append(out, in.name)
		}
		return strings.Join(out, ",")
	}
	// Before the new instance starts: the old one; after: the new one; a
	// table whose only instance starts later: that one.
	if got := names(pick(all, f, lsn(t, "0x00000015000000000000"))); got != "dbo_orders,dbo_other" {
		t.Fatalf("before v2: %s", got)
	}
	if got := names(pick(all, f, lsn(t, "0x00000020000000000001"))); got != "dbo_orders_v2,dbo_other" {
		t.Fatalf("at v2: %s", got)
	}
	if got := names(pick(all, f, lsn(t, "0x00000001000000000000"))); got != "dbo_orders,dbo_other" {
		t.Fatalf("before both: %s", got)
	}
	only, _ := NewFilter([]string{"dbo.other"})
	if got := names(pick(all, only, lsn(t, "0x00000040000000000000"))); got != "dbo_other" {
		t.Fatalf("filtered: %s", got)
	}

	if next(lsn(t, "0x000000010000000000FF")) != lsn(t, "0x00000001000000000100") ||
		next(lsn(t, "0x00000001FFFFFFFFFFFF")) != lsn(t, "0x00000002000000000000") {
		t.Fatal("next")
	}
	a := changeRow{lsn: lsn(t, "0x00000001000000000001"), seq: lsn(t, "0x00000001000000000005"), op: 3}
	b := a
	b.op = 4
	c := a
	c.seq = lsn(t, "0x00000001000000000006")
	c.op = 1
	d := a
	d.lsn = lsn(t, "0x00000001000000000002")
	if !before(a, b) || before(b, a) || !before(b, c) || !before(c, d) || before(d, a) {
		t.Fatal("before")
	}
	if got := splitColumnList("[id], [we]]ird], plain"); strings.Join(got, "|") != "id|we]ird|plain" {
		t.Fatalf("splitColumnList: %q", got)
	}
	if quoteName("fn_x]y") != "[fn_x]]y]" {
		t.Fatal("quoteName")
	}
}

func TestNotSupported(t *testing.T) {
	s, err := New(Config{URL: "sqlserver://h?database=d"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Reset(t.Context()); !errors.Is(err, ErrNotSupported) {
		t.Fatal(err)
	}
	if _, _, err := s.StartBackfill(t.Context(), []string{"x"}); !errors.Is(err, ErrNotSupported) {
		t.Fatal(err)
	}
	if _, _, err := s.CancelBackfill(t.Context(), []string{"x"}); !errors.Is(err, ErrNotSupported) {
		t.Fatal(err)
	}
	if st, _ := s.Health(); st != "standby" || s.Flavor() != "sqlserver" {
		t.Fatal("initial state")
	}
}
