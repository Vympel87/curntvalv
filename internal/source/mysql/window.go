package mysql

import (
	"encoding/binary"
	"strings"
	"sync"

	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

// Backfill watermarks (design D36). A chunk of a table is read between two
// writes to the watermark table, a low and a high watermark, that the binlog
// delivers in commit order with everything else. Rows of the chunk whose
// key changed between the watermarks are dropped: the stream carries a
// newer version. The rest are unchanged from the read until the high
// watermark, so they are stored at its position.

// maxWindowKeys bounds the keys remembered while a chunk's window is open;
// a busier window is given up and the chunk read again.
const maxWindowKeys = 100_000

// chunk is one backfill chunk on its way from the table into the log.
type chunk struct {
	nonce    string
	table    string // "db.table"
	id       uint64
	afterKey [][]byte // MySQL text of the key columns, empty for the first chunk

	// Set by the reader before it writes the high watermark.
	ready   bool
	schema  *pb.Schema
	rows    []*pb.Row
	keys    []string // encoded primary key of each row
	lastKey [][]byte
	done    bool

	// Set by the stream.
	open    bool
	changed map[string]bool
	invalid string // why the chunk cannot be used, if it cannot

	// outcome receives "" when the chunk's rows were put into a batch, or
	// why it was given up.
	outcome chan string
}

// window is the chunk currently between its watermarks, shared by the
// backfill reader and the decoder.
type window struct {
	mu  sync.Mutex
	cur *chunk
}

// begin makes c the current chunk; a previous one is given up.
func (w *window) begin(c *chunk) {
	c.changed, c.outcome = map[string]bool{}, make(chan string, 1)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cur != nil {
		w.cur.outcome <- "replaced"
	}
	w.cur = c
}

// fill hands the rows read to the stream.
func (w *window) fill(c *chunk, schema *pb.Schema, rows []*pb.Row, keys []string, lastKey [][]byte, done bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	c.schema, c.rows, c.keys, c.lastKey, c.done, c.ready = schema, rows, keys, lastKey, done, true
}

// abandon gives c up if it is still current.
func (w *window) abandon(c *chunk) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cur == c {
		w.cur = nil
	}
}

// watermark handles a mark read from the watermark table. At the high
// watermark it returns the chunk to store, or nil.
func (w *window) watermark(mark string) *chunk {
	kind, nonce, _ := strings.Cut(mark, " ")
	w.mu.Lock()
	defer w.mu.Unlock()
	c := w.cur
	if c == nil || c.nonce != nonce {
		return nil // an earlier session's, or another cluster's
	}
	switch kind {
	case "low":
		c.open = true
		return nil
	case "high":
		w.cur = nil
		switch {
		case !c.open:
			c.outcome <- "high watermark before the low one"
		case c.invalid != "":
			c.outcome <- c.invalid
		case !c.ready:
			c.outcome <- "rows not read before the high watermark"
		default:
			return c
		}
	}
	return nil
}

// observe records a change of table seen in the stream while a window is
// open. A nil schema means a statement that changes the whole table.
func (w *window) observe(table string, s *pb.Schema, rows ...*pb.Row) {
	w.mu.Lock()
	defer w.mu.Unlock()
	c := w.cur
	if c == nil || !c.open || c.invalid != "" || table != c.table {
		return
	}
	if s == nil {
		c.invalid = "table truncated or altered"
		return
	}
	for _, r := range rows {
		if r == nil {
			continue
		}
		k, ok := rowKey(s, r)
		if !ok {
			c.invalid = "change without its primary key"
			return
		}
		c.changed[k] = true
	}
	if len(c.changed) > maxWindowKeys {
		c.invalid = "too many changes while the chunk was read"
	}
}

// fail gives the open chunk up, whatever its table: the stream cannot tell
// whether a statement touched it.
func (w *window) fail(why string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if c := w.cur; c != nil && c.open && c.invalid == "" {
		c.invalid = why
	}
}

// rowKey encodes the values of the key columns of a converted row. Rows of
// the stream and of a chunk are converted the same way (types.go), so equal
// keys give equal encodings.
func rowKey(s *pb.Schema, r *pb.Row) (string, bool) {
	var vals [][]byte
	for i, c := range s.GetColumns() {
		if !c.GetKey() {
			continue
		}
		if i >= len(r.GetValues()) || r.GetValues()[i].GetKind() != pb.ValueKind_VALUE_KIND_TEXT {
			return "", false
		}
		vals = append(vals, r.GetValues()[i].GetData())
	}
	if len(vals) == 0 {
		return "", false
	}
	return encodeKey(vals), true
}

// encodeKey encodes key values for comparison: each one length-prefixed.
func encodeKey(vals [][]byte) string {
	var b []byte
	for _, v := range vals {
		b = binary.AppendUvarint(b, uint64(len(v)))
		b = append(b, v...)
	}
	return string(b)
}

// events returns the chunk's rows that did not change in the window.
func (c *chunk) events() []*pb.Event {
	var out []*pb.Event
	for i, r := range c.rows {
		if !c.changed[c.keys[i]] {
			out = append(out, &pb.Event{SchemaId: c.schema.GetId(), Op: pb.Op_OP_BACKFILL, After: r})
		}
	}
	return out
}
