// Package gtid holds MySQL GTID sets (design D35): the position of the
// MySQL source is the set of transactions the cluster has stored. The
// canonical text form is MySQL's own: source UUIDs in lower case and sorted,
// each followed by its merged intervals, e.g.
//
//	3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5:7,4ab5...:1-3
//
// Every node computes the same form for the same set, so it can be stored
// in the state machine and compared byte for byte.
package gtid

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// ErrSyntax means a GTID or GTID set could not be parsed.
var ErrSyntax = errors.New("gtid: bad syntax")

// interval is the closed range [lo, hi] of transaction numbers.
type interval struct{ lo, hi uint64 }

// Set is a GTID set. The zero value is empty and ready to use. Not safe for
// concurrent use.
type Set struct {
	m map[string][]interval // uuid -> sorted, disjoint, non-adjacent
}

// GTID is one transaction: the server UUID (lower case) and its number.
type GTID struct {
	UUID string
	GNO  uint64
}

func (g GTID) String() string { return g.UUID + ":" + strconv.FormatUint(g.GNO, 10) }

// ParseGTID parses "uuid:gno".
func ParseGTID(s string) (GTID, error) {
	u, n, ok := strings.Cut(strings.TrimSpace(s), ":")
	if !ok {
		return GTID{}, fmt.Errorf("%w: gtid %q", ErrSyntax, s)
	}
	u, err := normUUID(u)
	if err != nil {
		return GTID{}, err
	}
	gno, err := strconv.ParseUint(n, 10, 64)
	if err != nil || gno == 0 {
		return GTID{}, fmt.Errorf("%w: gtid %q", ErrSyntax, s)
	}
	return GTID{UUID: u, GNO: gno}, nil
}

// normUUID checks the 8-4-4-4-12 hex form and returns it in lower case.
func normUUID(u string) (string, error) {
	u = strings.ToLower(strings.TrimSpace(u))
	if len(u) != 36 {
		return "", fmt.Errorf("%w: uuid %q", ErrSyntax, u)
	}
	for i, c := range u {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return "", fmt.Errorf("%w: uuid %q", ErrSyntax, u)
			}
		default:
			if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
				return "", fmt.Errorf("%w: uuid %q", ErrSyntax, u)
			}
		}
	}
	return u, nil
}

// Parse parses a GTID set in MySQL's text form. Whitespace and newlines (as
// in @@gtid_executed) are ignored; the empty string is the empty set.
// Tagged GTIDs (MySQL 8.3) are not supported.
func Parse(s string) (Set, error) {
	var set Set
	s = strings.Join(strings.Fields(s), "")
	if s == "" {
		return set, nil
	}
	for part := range strings.SplitSeq(s, ",") {
		fields := strings.Split(part, ":")
		if len(fields) < 2 {
			return Set{}, fmt.Errorf("%w: %q", ErrSyntax, part)
		}
		u, err := normUUID(fields[0])
		if err != nil {
			return Set{}, err
		}
		for _, r := range fields[1:] {
			a, b, isRange := strings.Cut(r, "-")
			lo, err := strconv.ParseUint(a, 10, 64)
			if err != nil || lo == 0 {
				return Set{}, fmt.Errorf("%w: interval %q", ErrSyntax, r)
			}
			hi := lo
			if isRange {
				if hi, err = strconv.ParseUint(b, 10, 64); err != nil || hi < lo {
					return Set{}, fmt.Errorf("%w: interval %q", ErrSyntax, r)
				}
			}
			set.addRange(u, lo, hi)
		}
	}
	return set, nil
}

// MustParse is Parse for tests and constants; it returns the empty set on
// an error.
func MustParse(s string) Set {
	set, _ := Parse(s)
	return set
}

// Empty reports whether the set has no transactions.
func (s Set) Empty() bool { return len(s.m) == 0 }

// Clone returns an independent copy.
func (s Set) Clone() Set {
	if s.m == nil {
		return Set{}
	}
	c := Set{m: make(map[string][]interval, len(s.m))}
	for u, iv := range s.m {
		c.m[u] = slices.Clone(iv)
	}
	return c
}

// Add adds one transaction.
func (s *Set) Add(g GTID) { s.addRange(g.UUID, g.GNO, g.GNO) }

// AddSet adds every transaction of o.
func (s *Set) AddSet(o Set) {
	for u, iv := range o.m {
		for _, r := range iv {
			s.addRange(u, r.lo, r.hi)
		}
	}
}

func (s *Set) addRange(u string, lo, hi uint64) {
	if s.m == nil {
		s.m = map[string][]interval{}
	}
	iv := s.m[u]
	// Insert, then merge overlapping or adjacent intervals.
	i, _ := slices.BinarySearchFunc(iv, lo, func(r interval, lo uint64) int {
		switch {
		case r.lo < lo:
			return -1
		case r.lo > lo:
			return 1
		}
		return 0
	})
	iv = slices.Insert(iv, i, interval{lo, hi})
	out := iv[:0]
	for _, r := range iv {
		if n := len(out); n > 0 && r.lo <= out[n-1].hi+1 {
			out[n-1].hi = max(out[n-1].hi, r.hi)
			continue
		}
		out = append(out, r)
	}
	s.m[u] = out
}

// Contains reports whether g is in the set.
func (s Set) Contains(g GTID) bool {
	iv := s.m[g.UUID]
	_, found := slices.BinarySearchFunc(iv, g.GNO, func(r interval, n uint64) int {
		switch {
		case r.hi < n:
			return -1
		case r.lo > n:
			return 1
		}
		return 0
	})
	return found
}

// ContainsSet reports whether every transaction of o is in s.
func (s Set) ContainsSet(o Set) bool {
	for u, iv := range o.m {
		have := s.m[u]
		for _, r := range iv {
			// r must lie within a single interval of have (they are merged).
			if !slices.ContainsFunc(have, func(h interval) bool { return h.lo <= r.lo && r.hi <= h.hi }) {
				return false
			}
		}
	}
	return true
}

// Subtract returns the transactions of s that are not in o.
func (s Set) Subtract(o Set) Set {
	var out Set
	for u, iv := range s.m {
		sub := o.m[u]
		for _, r := range iv {
			lo := r.lo
			for _, x := range sub {
				if x.hi < lo || x.lo > r.hi {
					continue
				}
				if x.lo > lo {
					out.addRange(u, lo, x.lo-1)
				}
				lo = x.hi + 1
				if x.hi >= r.hi {
					break
				}
			}
			if lo <= r.hi && lo != 0 {
				out.addRange(u, lo, r.hi)
			}
		}
	}
	return out
}

// Equal reports whether both sets hold the same transactions.
func (s Set) Equal(o Set) bool { return s.String() == o.String() }

// String returns the canonical text form.
func (s Set) String() string {
	uuids := make([]string, 0, len(s.m))
	for u := range s.m {
		uuids = append(uuids, u)
	}
	slices.Sort(uuids)
	var b strings.Builder
	for i, u := range uuids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(u)
		for _, r := range s.m[u] {
			b.WriteByte(':')
			b.WriteString(strconv.FormatUint(r.lo, 10))
			if r.hi != r.lo {
				b.WriteByte('-')
				b.WriteString(strconv.FormatUint(r.hi, 10))
			}
		}
	}
	return b.String()
}
