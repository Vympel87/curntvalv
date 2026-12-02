package gtid

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"strings"
)

// SQL Server positions (design D39) are log sequence numbers: 10 bytes
// that compare as bytes, written as SQL Server prints binary(10),
// "0x0000002A000001000003". The commit LSN of a transaction is its
// __$start_lsn in the change tables; a position is the commit LSN up to
// which every transaction is read.

// LSN is a SQL Server log sequence number. The zero value is the lowest.
type LSN [10]byte

// ParseLSN parses "0x" and 20 hexadecimal digits (either case).
func ParseLSN(s string) (LSN, error) {
	var l LSN
	s = strings.TrimSpace(s)
	if len(s) != 22 || (s[:2] != "0x" && s[:2] != "0X") {
		return l, fmt.Errorf("%w: sql server lsn %q", ErrSyntax, s)
	}
	if _, err := hex.Decode(l[:], []byte(s[2:])); err != nil {
		return l, fmt.Errorf("%w: sql server lsn %q", ErrSyntax, s)
	}
	return l, nil
}

// LSNOf returns the LSN of a binary(10) value.
func LSNOf(b []byte) (LSN, error) {
	var l LSN
	if len(b) != len(l) {
		return l, fmt.Errorf("%w: sql server lsn of %d bytes", ErrSyntax, len(b))
	}
	copy(l[:], b)
	return l, nil
}

// String returns SQL Server's form, upper case.
func (l LSN) String() string { return "0x" + strings.ToUpper(hex.EncodeToString(l[:])) }

// Compare returns -1, 0 or 1 as l is before, at or after o.
func (l LSN) Compare(o LSN) int { return bytes.Compare(l[:], o[:]) }

// IsZero reports whether l is the zero LSN.
func (l LSN) IsZero() bool { return l == LSN{} }
