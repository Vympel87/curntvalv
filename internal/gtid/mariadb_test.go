package gtid

import (
	"errors"
	"testing"
)

func TestMariaList(t *testing.T) {
	l, err := ParseList(" 1-2-7,0-1-100, 0-3-90 ")
	if err != nil {
		t.Fatal(err)
	}
	if got := l.String(); got != "0-1-100,1-2-7" {
		t.Fatalf("String = %q", got)
	}
	for g, want := range map[string]bool{"0-1-100": true, "0-9-50": true, "0-1-101": false, "1-2-8": false, "2-1-1": false} {
		x, err := ParseMariaGTID(g)
		if err != nil {
			t.Fatal(err)
		}
		if l.Contains(x) != want {
			t.Errorf("Contains(%s) = %v", g, !want)
		}
	}
	c := l.Clone()
	c.Add(MariaGTID{0, 5, 101})
	c.Add(MariaGTID{1, 2, 3}) // older: nothing
	c.Add(MariaGTID{4, 1, 1})
	if got := c.String(); got != "0-5-101,1-2-7,4-1-1" || l.String() != "0-1-100,1-2-7" {
		t.Fatalf("after Add %q (original %q)", got, l.String())
	}
	if !c.ContainsList(l) || l.ContainsList(c) || !l.ContainsList(List{}) {
		t.Fatal("ContainsList")
	}
	for _, bad := range []string{"0-1", "a-1-1", "0-1-1-1", "0-1-x", "0-4294967296-1"} {
		if _, err := ParseList(bad); !errors.Is(err, ErrSyntax) {
			t.Errorf("ParseList(%q): %v", bad, err)
		}
	}
}

func TestPos(t *testing.T) {
	var p Pos
	if p.Flavor() != Unknown || !p.Empty() || p.String() != "" || !p.ContainsPos(Pos{}) {
		t.Fatal("zero Pos")
	}
	if p.Contains(u1+":1") || p.Contains("0-1-1") {
		t.Fatal("empty position contains something")
	}
	if err := p.Add("0-1-5"); err != nil || p.Flavor() != MariaDB || !p.Contains("0-2-4") || p.Contains(u1+":1") {
		t.Fatalf("after a MariaDB gtid: %v %+v", err, p)
	}
	if err := p.Add(u1 + ":1"); !errors.Is(err, ErrSyntax) {
		t.Fatalf("mixed flavors: %v", err)
	}
	m := MustParsePos(u1 + ":1-5")
	if m.Flavor() != MySQL || !m.Contains(u1+":3") || m.ContainsPos(p) || p.ContainsPos(m) {
		t.Fatalf("MySQL position %+v", m)
	}
	if err := m.Add(u1 + ":6"); err != nil || m.String() != u1+":1-6" {
		t.Fatalf("%v %s", err, m)
	}
	q := MustParsePos("0-1-9,3-1-1")
	if !q.ContainsPos(p) || p.ContainsPos(q) || q.Clone().String() != "0-1-9,3-1-1" {
		t.Fatal("ContainsPos / Clone")
	}
	if _, err := ParsePos("0-1"); !errors.Is(err, ErrSyntax) {
		t.Fatalf("bad position: %v", err)
	}
	for s, want := range map[string]bool{u1 + ":4": true, "0-1-1": true, "x": false, u1: false, "": false} {
		if ValidGTID(s) != want {
			t.Errorf("ValidGTID(%q) = %v", s, !want)
		}
	}
	if PosOf(Set{}).Flavor() != Unknown || PosOfList(MustParseListT(t, "0-1-1")).Flavor() != MariaDB {
		t.Fatal("PosOf")
	}
}

func MustParseListT(t *testing.T, s string) List {
	t.Helper()
	l, err := ParseList(s)
	if err != nil {
		t.Fatal(err)
	}
	return l
}
