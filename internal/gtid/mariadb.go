package gtid

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// MariaDB GTIDs (design D38) are domain-server-sequence. A position is the
// last GTID of each replication domain, e.g. "0-1-100,1-2-7": with
// gtid_strict_mode, sequence numbers only grow within a domain, so a
// transaction is in the position when its sequence number is at most the
// domain's.

// MariaGTID is one MariaDB transaction.
type MariaGTID struct {
	Domain, Server uint32
	Seq            uint64
}

func (g MariaGTID) String() string {
	return fmt.Sprintf("%d-%d-%d", g.Domain, g.Server, g.Seq)
}

// ParseMariaGTID parses "domain-server-sequence".
func ParseMariaGTID(s string) (MariaGTID, error) {
	parts := strings.Split(strings.TrimSpace(s), "-")
	if len(parts) != 3 {
		return MariaGTID{}, fmt.Errorf("%w: mariadb gtid %q", ErrSyntax, s)
	}
	d, err1 := strconv.ParseUint(parts[0], 10, 32)
	sv, err2 := strconv.ParseUint(parts[1], 10, 32)
	n, err3 := strconv.ParseUint(parts[2], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return MariaGTID{}, fmt.Errorf("%w: mariadb gtid %q", ErrSyntax, s)
	}
	return MariaGTID{Domain: uint32(d), Server: uint32(sv), Seq: n}, nil
}

// List is a MariaDB position: the last GTID per domain. The zero value is
// empty and ready to use.
type List struct {
	m map[uint32]MariaGTID
}

// ParseList parses a comma-separated GTID list ("" is empty). A domain
// given twice keeps its highest sequence number.
func ParseList(s string) (List, error) {
	var l List
	s = strings.Join(strings.Fields(s), "")
	if s == "" {
		return l, nil
	}
	for part := range strings.SplitSeq(s, ",") {
		g, err := ParseMariaGTID(part)
		if err != nil {
			return List{}, err
		}
		l.Add(g)
	}
	return l, nil
}

// Empty reports whether the list has no domain.
func (l List) Empty() bool { return len(l.m) == 0 }

// Clone returns an independent copy.
func (l List) Clone() List {
	if l.m == nil {
		return List{}
	}
	c := List{m: make(map[uint32]MariaGTID, len(l.m))}
	for d, g := range l.m {
		c.m[d] = g
	}
	return c
}

// Add moves g's domain forward to g; an older GTID changes nothing.
func (l *List) Add(g MariaGTID) {
	if l.m == nil {
		l.m = map[uint32]MariaGTID{}
	}
	if cur, ok := l.m[g.Domain]; !ok || g.Seq > cur.Seq {
		l.m[g.Domain] = g
	}
}

// Contains reports whether g is at or before its domain's position.
func (l List) Contains(g MariaGTID) bool {
	cur, ok := l.m[g.Domain]
	return ok && g.Seq <= cur.Seq
}

// ContainsList reports whether every domain of o is at or behind l's.
func (l List) ContainsList(o List) bool {
	for _, g := range o.m {
		if !l.Contains(g) {
			return false
		}
	}
	return true
}

// Domain returns the position of a domain.
func (l List) Domain(d uint32) (MariaGTID, bool) {
	g, ok := l.m[d]
	return g, ok
}

// Domains returns the GTIDs of the list in domain order.
func (l List) Domains() []MariaGTID {
	out := make([]MariaGTID, 0, len(l.m))
	for _, g := range l.m {
		out = append(out, g)
	}
	slices.SortFunc(out, func(a, b MariaGTID) int { return int(int64(a.Domain) - int64(b.Domain)) })
	return out
}

// String returns the canonical form: domains in order.
func (l List) String() string {
	gs := l.Domains()
	parts := make([]string, len(gs))
	for i, g := range gs {
		parts[i] = g.String()
	}
	return strings.Join(parts, ",")
}

// Flavor is the kind of GTID a position holds.
type Flavor uint8

const (
	// Unknown is an empty position, which may become either.
	Unknown Flavor = iota
	MySQL
	MariaDB
	// MSSQL is a SQL Server position, an LSN (design D39).
	MSSQL
)

func (f Flavor) String() string {
	switch f {
	case MySQL:
		return "mysql"
	case MariaDB:
		return "mariadb"
	case MSSQL:
		return "sqlserver"
	}
	return "unknown"
}

// FlavorOf tells the flavor of a GTID or position from its syntax: MySQL's
// has a colon, MariaDB's dashes only, a SQL Server LSN starts with 0x.
func FlavorOf(s string) Flavor {
	s = strings.TrimSpace(s)
	switch {
	case s == "":
		return Unknown
	case strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X"):
		return MSSQL
	case strings.Contains(s, ":"):
		return MySQL
	}
	return MariaDB
}

// Pos is a source position of any flavor: a MySQL GTID set, a MariaDB
// GTID list or a SQL Server LSN. The zero value is an empty position of
// unknown flavor; the first transaction added decides it. Not safe for
// concurrent use.
type Pos struct {
	flavor Flavor
	set    Set
	list   List
	lsn    LSN // MSSQL: every transaction up to and including lsn
}

// ParsePos parses a position in either flavor's text form.
func ParsePos(s string) (Pos, error) {
	var p Pos
	var err error
	switch p.flavor = FlavorOf(s); p.flavor {
	case MySQL:
		p.set, err = Parse(s)
	case MariaDB:
		p.list, err = ParseList(s)
	case MSSQL:
		p.lsn, err = ParseLSN(s)
	}
	if err != nil {
		return Pos{}, err
	}
	return p, nil
}

// MustParsePos is ParsePos for tests; it returns an empty position on an
// error.
func MustParsePos(s string) Pos {
	p, _ := ParsePos(s)
	return p
}

// PosOf wraps a MySQL set.
func PosOf(s Set) Pos {
	if s.Empty() {
		return Pos{}
	}
	return Pos{flavor: MySQL, set: s.Clone()}
}

// PosOfList wraps a MariaDB list.
func PosOfList(l List) Pos {
	if l.Empty() {
		return Pos{}
	}
	return Pos{flavor: MariaDB, list: l.Clone()}
}

// PosOfLSN returns the SQL Server position up to and including l.
func PosOfLSN(l LSN) Pos { return Pos{flavor: MSSQL, lsn: l} }

// LSN returns the SQL Server position (zero for another flavor).
func (p Pos) LSN() LSN { return p.lsn }

// Flavor returns the position's flavor; Unknown while it is empty.
func (p Pos) Flavor() Flavor { return p.flavor }

// Set returns the MySQL set (empty for another flavor).
func (p Pos) Set() Set { return p.set }

// List returns the MariaDB list (empty for another flavor).
func (p Pos) List() List { return p.list }

// Empty reports whether the position holds no transaction.
func (p Pos) Empty() bool { return p.flavor != MSSQL && p.set.Empty() && p.list.Empty() }

// Clone returns an independent copy.
func (p Pos) Clone() Pos {
	return Pos{flavor: p.flavor, set: p.set.Clone(), list: p.list.Clone(), lsn: p.lsn}
}

// Add adds one transaction, given in its flavor's text form. A GTID of the
// other flavor is an error.
func (p *Pos) Add(g string) error {
	f := FlavorOf(g)
	if p.flavor != Unknown && f != p.flavor {
		return fmt.Errorf("%w: %s gtid %q in a %s position", ErrSyntax, f, g, p.flavor)
	}
	switch f {
	case MySQL:
		x, err := ParseGTID(g)
		if err != nil {
			return err
		}
		p.set.Add(x)
	case MariaDB:
		x, err := ParseMariaGTID(g)
		if err != nil {
			return err
		}
		p.list.Add(x)
	case MSSQL:
		x, err := ParseLSN(g)
		if err != nil {
			return err
		}
		if p.flavor == Unknown || x.Compare(p.lsn) > 0 {
			p.lsn = x
		}
	default:
		return fmt.Errorf("%w: empty gtid", ErrSyntax)
	}
	p.flavor = f
	return nil
}

// Contains reports whether the transaction g is in the position; a GTID
// that does not parse, or of the other flavor, is not.
func (p Pos) Contains(g string) bool {
	switch FlavorOf(g) {
	case MySQL:
		x, err := ParseGTID(g)
		return err == nil && p.flavor == MySQL && p.set.Contains(x)
	case MariaDB:
		x, err := ParseMariaGTID(g)
		return err == nil && p.flavor == MariaDB && p.list.Contains(x)
	case MSSQL:
		x, err := ParseLSN(g)
		return err == nil && p.flavor == MSSQL && x.Compare(p.lsn) <= 0
	}
	return false
}

// ContainsPos reports whether every transaction of o is in p. An empty o
// is in any position; positions of different flavors contain nothing of
// each other.
func (p Pos) ContainsPos(o Pos) bool {
	switch {
	case o.Empty():
		return true
	case o.flavor != p.flavor:
		return false
	case p.flavor == MySQL:
		return p.set.ContainsSet(o.set)
	case p.flavor == MSSQL:
		return o.lsn.Compare(p.lsn) <= 0
	}
	return p.list.ContainsList(o.list)
}

// String returns the canonical text form of the position's flavor.
func (p Pos) String() string {
	switch p.flavor {
	case MariaDB:
		return p.list.String()
	case MSSQL:
		return p.lsn.String()
	}
	return p.set.String()
}

// ValidGTID reports whether s is a transaction id of any flavor: a GTID,
// or the commit LSN of a SQL Server transaction.
func ValidGTID(s string) bool {
	var err error
	switch FlavorOf(s) {
	case MySQL:
		_, err = ParseGTID(s)
	case MSSQL:
		_, err = ParseLSN(s)
	default:
		_, err = ParseMariaGTID(s)
	}
	return err == nil
}

// Canonical returns a valid transaction id of any flavor in its canonical
// form, and s itself if it is not valid.
func Canonical(s string) string {
	switch FlavorOf(s) {
	case MySQL:
		if x, err := ParseGTID(s); err == nil {
			return x.String()
		}
	case MSSQL:
		if x, err := ParseLSN(s); err == nil {
			return x.String()
		}
	default:
		if x, err := ParseMariaGTID(s); err == nil {
			return x.String()
		}
	}
	return s
}
