package gtid

import (
	"errors"
	"testing"
)

func TestLSN(t *testing.T) {
	a, err := ParseLSN("0x0000002a000001000003")
	if err != nil {
		t.Fatal(err)
	}
	if a.String() != "0x0000002A000001000003" {
		t.Fatalf("String = %s", a)
	}
	b, err := LSNOf([]byte{0, 0, 0, 0x2a, 0, 0, 1, 0, 0, 4})
	if err != nil || a.Compare(b) != -1 || b.Compare(a) != 1 || a.Compare(a) != 0 || a.IsZero() || !(LSN{}).IsZero() {
		t.Fatalf("Compare: %v", err)
	}
	for _, bad := range []string{"", "0x00", "0000002A000001000003xx", "0x0000002A00000100000G", "1x0000002A000001000003"} {
		if _, err := ParseLSN(bad); !errors.Is(err, ErrSyntax) {
			t.Errorf("ParseLSN(%q): %v", bad, err)
		}
	}
	if _, err := LSNOf(make([]byte, 9)); !errors.Is(err, ErrSyntax) {
		t.Fatal("LSNOf short")
	}
}

func TestPosMSSQL(t *testing.T) {
	const (
		l1 = "0x00000025000001000003"
		l2 = "0x00000025000001A00002"
		l3 = "0x00000026000000100001"
	)
	if FlavorOf(l1) != MSSQL || FlavorOf(" 0X00000025000001000003") != MSSQL || MSSQL.String() != "sqlserver" {
		t.Fatal("FlavorOf")
	}
	var p Pos
	if err := p.Add(l2); err != nil || p.Flavor() != MSSQL || p.Empty() {
		t.Fatalf("Add: %v %+v", err, p)
	}
	if !p.Contains(l1) || !p.Contains(l2) || p.Contains(l3) || p.Contains("0-1-1") {
		t.Fatal("Contains")
	}
	if err := p.Add(l1); err != nil || p.String() != l2 {
		t.Fatalf("an older LSN moved the position: %v %s", err, p)
	}
	if err := p.Add("0-1-1"); !errors.Is(err, ErrSyntax) {
		t.Fatalf("mixed flavors: %v", err)
	}
	q := MustParsePos(l3)
	if !q.ContainsPos(p) || p.ContainsPos(q) || !p.ContainsPos(Pos{}) || p.ContainsPos(MustParsePos("0-1-1")) {
		t.Fatal("ContainsPos")
	}
	zero := PosOfLSN(LSN{})
	if zero.Empty() || zero.Flavor() != MSSQL || !p.ContainsPos(zero) || zero.ContainsPos(p) {
		t.Fatal("zero LSN position")
	}
	if c := q.Clone(); c.LSN() != q.LSN() || c.String() != l3 {
		t.Fatal("Clone")
	}
	if !ValidGTID(l1) || ValidGTID("0x12") || Canonical("0x00000025000001a00002") != l2 || Canonical("0x1") != "0x1" {
		t.Fatal("ValidGTID / Canonical")
	}
}
