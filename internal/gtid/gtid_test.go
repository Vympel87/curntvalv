package gtid

import (
	"errors"
	"testing"
)

const (
	u1 = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	u2 = "4ab5e5f0-71ca-11e1-9e33-c80aa9429562"
)

func TestParseCanonical(t *testing.T) {
	cases := map[string]string{
		"":                                       "",
		u1 + ":1-5":                              u1 + ":1-5",
		u1 + ":7:1-5:6":                          u1 + ":1-7",
		u1 + ":3-4:1-2:9-9":                      u1 + ":1-4:9",
		"  " + u2 + ":1,\n" + u1 + ":2-3 ":       u1 + ":2-3," + u2 + ":1",
		"3E11FA47-71CA-11E1-9E33-C80AA9429562:1": u1 + ":1",
		u1 + ":1-3," + u1 + ":4":                 u1 + ":1-4",
	}
	for in, want := range cases {
		s, err := Parse(in)
		if err != nil {
			t.Fatalf("Parse(%q): %v", in, err)
		}
		if got := s.String(); got != want {
			t.Errorf("Parse(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseErrors(t *testing.T) {
	for _, in := range []string{
		u1, u1 + ":", u1 + ":0", u1 + ":5-3", u1 + ":a", "nope:1",
		"3e11fa47-71ca-11e1-9e33-c80aa942956:1", u1 + ":1-", "tag:" + u1 + ":1",
	} {
		if _, err := Parse(in); !errors.Is(err, ErrSyntax) {
			t.Errorf("Parse(%q) err = %v, want ErrSyntax", in, err)
		}
	}
	for _, in := range []string{u1, u1 + ":0", u1 + ":1-2", "x:1"} {
		if _, err := ParseGTID(in); !errors.Is(err, ErrSyntax) {
			t.Errorf("ParseGTID(%q) err = %v, want ErrSyntax", in, err)
		}
	}
}

func TestAddContains(t *testing.T) {
	var s Set
	if !s.Empty() || s.String() != "" {
		t.Fatal("zero set not empty")
	}
	for _, n := range []uint64{5, 3, 4, 10, 1} {
		s.Add(GTID{u1, n})
	}
	if got, want := s.String(), u1+":1:3-5:10"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	s.Add(GTID{u1, 2})
	if got, want := s.String(), u1+":1-5:10"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	for n, want := range map[uint64]bool{1: true, 5: true, 6: false, 9: false, 10: true, 11: false} {
		if s.Contains(GTID{u1, n}) != want {
			t.Errorf("Contains(%d) = %v", n, !want)
		}
	}
	if s.Contains(GTID{u2, 1}) {
		t.Error("Contains of another uuid")
	}
	g, err := ParseGTID(" " + u1 + ":10 ")
	if err != nil || !s.Contains(g) || g.String() != u1+":10" {
		t.Errorf("ParseGTID = %v, %v", g, err)
	}
}

func TestContainsSetSubtract(t *testing.T) {
	s := MustParse(u1 + ":1-10:20-30," + u2 + ":1-5")
	yes := []string{"", u1 + ":1-10", u1 + ":3:25-30," + u2 + ":5", s.String()}
	no := []string{u1 + ":1-11", u1 + ":10-20", u2 + ":6", "5ab5e5f0-71ca-11e1-9e33-c80aa9429562:1"}
	for _, o := range yes {
		if !s.ContainsSet(MustParse(o)) {
			t.Errorf("ContainsSet(%q) = false", o)
		}
	}
	for _, o := range no {
		if s.ContainsSet(MustParse(o)) {
			t.Errorf("ContainsSet(%q) = true", o)
		}
	}
	cases := []struct{ sub, want string }{
		{"", s.String()},
		{s.String(), ""},
		{u1 + ":5", u1 + ":1-4:6-10:20-30," + u2 + ":1-5"},
		{u1 + ":1-25," + u2 + ":2-3", u1 + ":26-30," + u2 + ":1:4-5"},
		{u1 + ":8-22:28", u1 + ":1-7:23-27:29-30," + u2 + ":1-5"},
	}
	for _, c := range cases {
		if got := s.Subtract(MustParse(c.sub)).String(); got != c.want {
			t.Errorf("Subtract(%q) = %q, want %q", c.sub, got, c.want)
		}
	}
}

func TestCloneAddSet(t *testing.T) {
	a := MustParse(u1 + ":1-3")
	b := a.Clone()
	b.AddSet(MustParse(u1 + ":4-6," + u2 + ":1"))
	if a.String() != u1+":1-3" {
		t.Fatalf("clone shares state: %q", a.String())
	}
	if got, want := b.String(), u1+":1-6,"+u2+":1"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if !b.Equal(MustParse(u2 + ":1," + u1 + ":1-6")) {
		t.Fatal("Equal false")
	}
	var z Set
	if !z.Clone().Empty() {
		t.Fatal("clone of zero set")
	}
}
