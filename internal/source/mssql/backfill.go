package mssql

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	mssqldb "github.com/microsoft/go-mssqldb"
	"google.golang.org/protobuf/proto"

	"github.com/Vympel87/curntvalv/internal/fsm"
	"github.com/Vympel87/curntvalv/internal/gtid"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
	"github.com/Vympel87/curntvalv/internal/raft"
)

// Backfill (design D40): rows that existed before capture began are read
// from the tables in key order, one chunk at a time, between watermarks
// (window.go), and stored in the log as OP_BACKFILL events, as for MySQL
// (D36).

var (
	// ErrBackfillTable means a table cannot be backfilled: it does not
	// exist, is not captured, has no key or a key column of a type that
	// cannot be paged by; or the watermark table is not set up.
	ErrBackfillTable = errors.New("sqlserver: cannot backfill")
	// ErrNoBackfill means a cancel named a table without a pending backfill.
	ErrNoBackfill = errors.New("sqlserver: no pending backfill")
)

// DefaultWatermarkTable is the watermark table unless
// Config.WatermarkTable says otherwise.
const DefaultWatermarkTable = "dbo.curntvalv_watermark"

// splitTable splits "schema.table"; a name without a schema is in dbo.
func splitTable(name string) (schema, table string) {
	if s, t, ok := strings.Cut(name, "."); ok {
		return s, t
	}
	return "dbo", name
}

// sameTable compares names as SQL Server's default collations do.
func sameTable(schema, table, name string) bool {
	s, t := splitTable(name)
	return strings.EqualFold(schema, s) && strings.EqualFold(table, t)
}

// bfTable is what a backfill needs to know about a table: the capture
// instance the stream reads it from, its schema as the stream builds it,
// and the key columns.
type bfTable struct {
	in   instance
	t    *table
	keys []int // indexes of the key columns, in key order
}

func (b bfTable) qualified() string { return b.in.schema + "." + b.in.table }

// tableInstance returns the capture instance the stream reads a table from
// now: of its instances, the newest that covers the current max LSN.
func tableInstance(all []instance, schema, name string, maxLSN gtid.LSN) (instance, bool) {
	var ins []instance
	for _, in := range all {
		if strings.EqualFold(in.schema, schema) && strings.EqualFold(in.table, name) {
			ins = append(ins, in)
		}
	}
	f := &Filter{}
	got := pick(ins, f, maxLSN)
	if len(got) == 0 {
		return instance{}, false
	}
	return got[0], true
}

// pageable reports whether a key column's type sorts and compares in SQL
// Server as its text form converts back: not the types without an order,
// and not temporal values with 100 ns digits, which the text drops.
func pageable(c column) bool {
	switch c.typ {
	case "xml", "text", "ntext", "image", "sql_variant", "geography", "geometry", "hierarchyid", "timestamp", "rowversion":
		return false
	case "datetime2", "time", "datetimeoffset":
		return c.hasPrec && c.scale <= 6
	}
	return true
}

// keyArg converts a key value from its text (as stored in last_key) back
// to a parameter of the column's type.
func keyArg(c column, v []byte) (any, error) {
	s := string(v)
	switch c.typ {
	case "bit":
		return s == "t", nil
	case "tinyint", "smallint", "int", "bigint":
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: key value %q: %v", ErrProtocol, s, err)
		}
		return n, nil
	case "real", "float":
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: key value %q: %v", ErrProtocol, s, err)
		}
		return f, nil
	case "char", "varchar":
		return mssqldb.VarChar(s), nil
	case "binary", "varbinary":
		b, err := hex.DecodeString(strings.TrimPrefix(s, `\x`))
		if err != nil {
			return nil, fmt.Errorf("%w: key value %q: %v", ErrProtocol, s, err)
		}
		return b, nil
	case "datetimeoffset":
		return strings.TrimSuffix(s, "+00") + " +00:00", nil
	}
	// Numbers, uniqueidentifier, dates and times as text SQL Server
	// converts to the column's type.
	return s, nil
}

// loadTable resolves a table for a backfill.
func (s *Source) loadTable(ctx context.Context, db *sql.DB, name string) (bfTable, error) {
	schema, tname := splitTable(name)
	all, err := listInstances(ctx, db)
	if err != nil {
		return bfTable{}, err
	}
	var b []byte
	if err := db.QueryRowContext(ctx, "SELECT sys.fn_cdc_get_max_lsn()").Scan(&b); err != nil {
		return bfTable{}, fmt.Errorf("sqlserver: read the max LSN: %w", err)
	}
	maxLSN, _ := gtid.LSNOf(b)
	in, ok := tableInstance(all, schema, tname, maxLSN)
	if !ok {
		return bfTable{}, fmt.Errorf("%w %s.%s: no capture instance (sys.sp_cdc_enable_table)", ErrBackfillTable, schema, tname)
	}
	if !s.capture.Match(in.schema, in.table) || s.isWatermark(in.schema, in.table) {
		return bfTable{}, fmt.Errorf("%w %s.%s: not captured (--mssql-tables %s)", ErrBackfillTable, in.schema, in.table, s.capture)
	}
	if len(in.keys) == 0 {
		return bfTable{}, fmt.Errorf("%w %s.%s: no primary key or unique index", ErrBackfillTable, in.schema, in.table)
	}
	// The captured columns as the table's own result set types them, which
	// are the change function's: the schema id matches the stream's.
	q := "SELECT TOP (0) " + columnList(in.columns) + " FROM " + quoteName(in.schema) + "." + quoteName(in.table)
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return bfTable{}, fmt.Errorf("sqlserver: read columns of %s.%s: %w", in.schema, in.table, err)
	}
	cts, err := rows.ColumnTypes()
	rows.Close()
	if err != nil {
		return bfTable{}, fmt.Errorf("sqlserver: read columns of %s.%s: %w", in.schema, in.table, err)
	}
	var cols []column
	for _, ct := range cts {
		cols = append(cols, newColumn(ct))
	}
	bt := bfTable{in: in, t: newTable(in.schema, in.table, cols, in.keys)}
	for _, k := range in.keys {
		i := slices.IndexFunc(cols, func(c column) bool { return strings.EqualFold(c.name, k) })
		if i < 0 {
			return bfTable{}, fmt.Errorf("%w %s: key column %s is not captured", ErrBackfillTable, bt.qualified(), k)
		}
		if !pageable(cols[i]) {
			return bfTable{}, fmt.Errorf("%w %s: key column %s has a type backfill cannot page by (%s)",
				ErrBackfillTable, bt.qualified(), k, cols[i].sourceTy)
		}
		bt.keys = append(bt.keys, i)
	}
	return bt, nil
}

func columnList(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = quoteName(n)
	}
	return strings.Join(q, ", ")
}

// readChunk reads the rows after afterKey in key order, at most
// limits.MaxEvents rows and about limits.MaxBytes. The read takes shared
// locks (READCOMMITTEDLOCK, also under read committed snapshot): a row is
// seen only once the transaction that wrote it has written its commit
// record, so whatever the read sees committed before the high watermark
// (design D40). done means there are no more rows.
func readChunk(ctx context.Context, db *sql.DB, bt bfTable, afterKey [][]byte, limits Limits) (rows []*pb.Row, keys []string, lastKey [][]byte, done bool, err error) {
	cols := bt.t.cols
	keyCols := make([]string, len(bt.keys))
	for i, k := range bt.keys {
		keyCols[i] = quoteName(cols[k].name)
	}
	var args []any
	where := ""
	if len(afterKey) > 0 {
		if len(afterKey) != len(bt.keys) {
			return nil, nil, nil, false, fmt.Errorf("%w: stored key has %d values for %d key columns", ErrProtocol, len(afterKey), len(bt.keys))
		}
		// (k1 > v1) OR (k1 = v1 AND k2 > v2) OR ...
		var ors []string
		for i := range bt.keys {
			var ands []string
			for j := 0; j < i; j++ {
				ands = append(ands, fmt.Sprintf("%s = @p%d", keyCols[j], j+1))
			}
			ands = append(ands, fmt.Sprintf("%s > @p%d", keyCols[i], i+1))
			ors = append(ors, "("+strings.Join(ands, " AND ")+")")
		}
		where = " WHERE " + strings.Join(ors, " OR ")
		for i, v := range afterKey {
			a, err := keyArg(cols[bt.keys[i]], v)
			if err != nil {
				return nil, nil, nil, false, err
			}
			args = append(args, a)
		}
	}
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.name
	}
	q := fmt.Sprintf("SELECT TOP (%d) %s FROM %s.%s WITH (READCOMMITTEDLOCK)%s ORDER BY %s", limits.MaxEvents,
		columnList(names), quoteName(bt.in.schema), quoteName(bt.in.table), where, strings.Join(keyCols, ", "))
	r, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, nil, nil, false, fmt.Errorf("sqlserver: read %s: %w", bt.qualified(), err)
	}
	defer r.Close()
	size, full := 0, false
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for r.Next() {
		if err := r.Scan(ptrs...); err != nil {
			return nil, nil, nil, false, fmt.Errorf("sqlserver: read %s: %w", bt.qualified(), err)
		}
		row, err := bt.t.row(vals)
		if err != nil {
			return nil, nil, nil, false, err
		}
		k, ok := rowKey(bt.t.schema, row)
		if !ok {
			return nil, nil, nil, false, fmt.Errorf("%w %s: a key value is NULL", ErrBackfillTable, bt.qualified())
		}
		lastKey = make([][]byte, len(bt.keys))
		for j, kc := range bt.keys {
			lastKey[j] = slices.Clone(row.GetValues()[kc].GetData())
		}
		rows, keys = append(rows, row), append(keys, k)
		size += proto.Size(row)
		if size >= limits.MaxBytes {
			full = true
			break
		}
	}
	if err := r.Err(); err != nil {
		return nil, nil, nil, false, fmt.Errorf("sqlserver: read %s: %w", bt.qualified(), err)
	}
	return rows, keys, lastKey, !full && len(rows) < limits.MaxEvents, nil
}

func newNonce() string {
	b := make([]byte, 12)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// isWatermark reports whether schema.table is the watermark table.
func (s *Source) isWatermark(schema, table string) bool {
	return sameTable(schema, table, s.cfg.WatermarkTable)
}

// writeWatermark sets the watermark table's single row to mark, in a
// transaction of its own.
func (s *Source) writeWatermark(ctx context.Context, db *sql.DB, mark string) error {
	schema, name := splitTable(s.cfg.WatermarkTable)
	t := quoteName(schema) + "." + quoteName(name)
	q := "UPDATE " + t + " SET mark = @p1 WHERE id = 1; IF @@ROWCOUNT = 0 INSERT INTO " + t + " (id, mark) VALUES (1, @p1)"
	if _, err := db.ExecContext(ctx, q, mark); err != nil {
		return fmt.Errorf("sqlserver: write backfill watermark to %s: %w", s.cfg.WatermarkTable, err)
	}
	return nil
}

// checkWatermark checks that the watermark table exists with a capture
// instance that has its mark column.
func (s *Source) checkWatermark(ctx context.Context, db *sql.DB) error {
	all, err := listInstances(ctx, db)
	if err != nil {
		return err
	}
	for _, in := range all {
		if s.isWatermark(in.schema, in.table) && slices.ContainsFunc(in.columns, func(c string) bool { return strings.EqualFold(c, "mark") }) {
			return nil
		}
	}
	schema, name := splitTable(s.cfg.WatermarkTable)
	return fmt.Errorf("%w: the watermark table %s.%s is missing or has no capture instance; as db_owner run "+
		"CREATE TABLE %s.%s (id tinyint PRIMARY KEY, mark varchar(64) NOT NULL); "+
		"EXEC sys.sp_cdc_enable_table @source_schema = N'%s', @source_name = N'%s', @role_name = NULL; "+
		"and GRANT INSERT, UPDATE, SELECT ON %s.%s to the login", ErrBackfillTable, schema, name,
		quoteName(schema), quoteName(name), schema, name, quoteName(schema), quoteName(name))
}

// nextBackfill returns the oldest pending backfill, or nil.
func nextBackfill(bfs []*pb.Backfill) *pb.Backfill {
	for _, bf := range bfs {
		if bf.GetState() == pb.BackfillState_BACKFILL_STATE_PENDING {
			return bf
		}
	}
	return nil
}

func findBackfill(bfs []*pb.Backfill, table string) *pb.Backfill {
	for _, bf := range bfs {
		if bf.GetTable() == table {
			return bf
		}
	}
	return nil
}

// permanent reports SQL Server errors that reading the table again will
// not fix: missing objects or columns, missing permissions.
func permanent(err error) bool {
	var me mssqldb.Error
	if !errors.As(err, &me) {
		return false
	}
	switch me.Number {
	case 208, 207, 229, 230, 297:
		return true
	}
	return false
}

// runBackfills runs pending backfills while the stream session lasts. It
// has its own connections and retries after errors, so a backfill problem
// never stops ingest.
func (s *Source) runBackfills(ctx context.Context, db *sql.DB, w *window, term uint64) {
	backoff := time.Second
	for ctx.Err() == nil {
		err := s.backfillLoop(ctx, db, w, term)
		if ctx.Err() != nil {
			return
		}
		s.log.Warn("backfill interrupted, retrying", "err", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 30*time.Second)
	}
}

func (s *Source) backfillLoop(ctx context.Context, db *sql.DB, w *window, term uint64) error {
	limits := s.cfg.Limits
	checked, retries := false, 0
	for {
		bf := nextBackfill(s.state.Backfills())
		if bf == nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}
		if !checked {
			if err := s.checkWatermark(ctx, db); err != nil {
				if errors.Is(err, ErrBackfillTable) {
					return s.failBackfill(ctx, term, bf, err)
				}
				return err
			}
			checked = true
		}
		bt, err := s.loadTable(ctx, db, bf.GetTable())
		if err == nil {
			var why string
			why, err = s.backfillChunk(ctx, db, w, bt, bf, limits)
			if err == nil && why != "" {
				// Normal under heavy writes to the chunk's keys; read it again.
				retries++
				s.log.Debug("backfill chunk given up, reading it again", "table", bf.GetTable(), "reason", why)
				if retries > 3 {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(min(time.Duration(retries)*100*time.Millisecond, 5*time.Second)):
					}
				}
				continue
			}
		}
		if errors.Is(err, ErrBackfillTable) || permanent(err) {
			if err := s.failBackfill(ctx, term, bf, err); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		retries = 0
		s.waitProgress(ctx, bf)
	}
}

func (s *Source) failBackfill(ctx context.Context, term uint64, bf *pb.Backfill, err error) error {
	s.log.Error("backfill failed", "table", bf.GetTable(), "err", err)
	_, perr := s.proposeIndex(ctx, term, &pb.BackfillCommand{FailTable: bf.GetTable(), FailId: bf.GetId(), FailError: err.Error()})
	return perr
}

// backfillChunk reads one chunk between watermarks and hands it to the
// stream. It returns why the chunk was given up, or "" when its rows were
// put into a batch.
func (s *Source) backfillChunk(ctx context.Context, db *sql.DB, w *window, bt bfTable, bf *pb.Backfill, limits Limits) (string, error) {
	ch := &chunk{nonce: newNonce(), table: bf.GetTable(), instance: bt.in.name, id: bf.GetId(), afterKey: bf.GetLastKey()}
	w.begin(ch)
	defer w.abandon(ch)
	if err := s.writeWatermark(ctx, db, "low "+ch.nonce); err != nil {
		return "", err
	}
	rows, keys, lastKey, done, err := readChunk(ctx, db, bt, ch.afterKey, limits)
	if err != nil {
		return "", err
	}
	w.fill(ch, bt.t.schema, rows, keys, lastKey, done)
	if s.afterChunkRead != nil {
		s.afterChunkRead()
	}
	if err := s.writeWatermark(ctx, db, "high "+ch.nonce); err != nil {
		return "", err
	}
	// The stream reaches the high watermark once the capture job has
	// copied it into the change table.
	select {
	case why := <-ch.outcome:
		return why, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// waitProgress waits until the stored state of bf changed: the chunk just
// handed to the stream was stored. A chunk the state machine did not take
// is read again after a while.
func (s *Source) waitProgress(ctx context.Context, bf *pb.Backfill) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if cur := findBackfill(s.state.Backfills(), bf.GetTable()); cur == nil || !proto.Equal(cur, bf) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (s *Source) proposeIndex(ctx context.Context, term uint64, cmd *pb.BackfillCommand) (uint64, error) {
	data, err := fsm.EncodeBackfill(cmd)
	if err != nil {
		return 0, err
	}
	p, err := s.node.ProposeAsync(ctx, term, data)
	if err != nil {
		return 0, err
	}
	return p.Wait(ctx)
}

// leaderTerm returns the current term if this node is the leader.
func (s *Source) leaderTerm(ctx context.Context) (uint64, error) {
	st, err := s.node.Status(ctx)
	if err != nil {
		return 0, err
	}
	if st.State != raft.StateLeader {
		return 0, &raft.NotLeaderError{Leader: st.Leader}
	}
	return st.Term, nil
}

// StartBackfill queues tables for a backfill (design D40) and returns the
// index of the command and the tables as "schema.table" (a name without a
// schema is in dbo). Every table must have a capture instance with a key,
// be captured, and the watermark table must be set up. Leader only.
func (s *Source) StartBackfill(ctx context.Context, tables []string) (uint64, []string, error) {
	if len(tables) == 0 {
		return 0, nil, fmt.Errorf("%w: no tables given", ErrBackfillTable)
	}
	term, err := s.leaderTerm(ctx)
	if err != nil {
		return 0, nil, err
	}
	db, err := s.open(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer db.Close()
	if err := s.checkWatermark(ctx, db); err != nil {
		return 0, nil, err
	}
	var names []string
	for _, name := range tables {
		bt, err := s.loadTable(ctx, db, name)
		if err != nil {
			return 0, nil, err
		}
		if !slices.Contains(names, bt.qualified()) {
			names = append(names, bt.qualified())
		}
	}
	idx, err := s.proposeIndex(ctx, term, &pb.BackfillCommand{Start: names})
	if err != nil {
		return 0, nil, err
	}
	s.log.Info("backfill started", "tables", names, "index", idx)
	return idx, names, nil
}

// CancelBackfill stops pending backfills. A table may be given as
// "schema.table", or by name alone if only one pending backfill has it.
// Leader only.
func (s *Source) CancelBackfill(ctx context.Context, tables []string) (uint64, []string, error) {
	term, err := s.leaderTerm(ctx)
	if err != nil {
		return 0, nil, err
	}
	if _, err := s.node.ReadIndex(ctx); err != nil {
		return 0, nil, err
	}
	var pending []string
	for _, bf := range s.state.Backfills() {
		if bf.GetState() == pb.BackfillState_BACKFILL_STATE_PENDING {
			pending = append(pending, bf.GetTable())
		}
	}
	var names []string
	for _, name := range tables {
		var match []string
		for _, p := range pending {
			if p == name || strings.HasSuffix(p, "."+name) {
				match = append(match, p)
			}
		}
		switch {
		case slices.Contains(match, name):
			match = []string{name}
		case len(match) == 0:
			return 0, nil, fmt.Errorf("%w of %s", ErrNoBackfill, name)
		case len(match) > 1:
			return 0, nil, fmt.Errorf("%w: %s is ambiguous (%s)", ErrNoBackfill, name, strings.Join(match, ", "))
		}
		names = append(names, match[0])
	}
	if len(names) == 0 {
		return 0, nil, fmt.Errorf("%w: no tables given", ErrNoBackfill)
	}
	idx, err := s.proposeIndex(ctx, term, &pb.BackfillCommand{Cancel: names})
	if err != nil {
		return 0, nil, err
	}
	s.log.Info("backfill cancelled", "tables", names, "index", idx)
	return idx, names, nil
}

// queueInitial starts a backfill of every captured table whose capture
// instance has a key, for a cluster that just stored its start position
// (Config.BackfillInitial).
func (s *Source) queueInitial(ctx context.Context, db *sql.DB, term uint64) error {
	if !s.cfg.BackfillInitial || len(s.state.Backfills()) > 0 {
		return nil
	}
	if err := s.checkWatermark(ctx, db); err != nil {
		return err
	}
	all, err := listInstances(ctx, db)
	if err != nil {
		return err
	}
	var names []string
	for _, in := range all {
		q := in.schema + "." + in.table
		if !s.capture.Match(in.schema, in.table) || s.isWatermark(in.schema, in.table) || slices.Contains(names, q) {
			continue
		}
		bt, err := s.loadTable(ctx, db, q)
		if errors.Is(err, ErrBackfillTable) {
			s.log.Warn("initial backfill skips a table", "err", err)
			continue
		}
		if err != nil {
			return err
		}
		names = append(names, bt.qualified())
	}
	if len(names) == 0 {
		return nil
	}
	idx, err := s.proposeIndex(ctx, term, &pb.BackfillCommand{Start: names})
	if err != nil {
		return err
	}
	s.log.Info("initial backfill queued", "tables", names, "index", idx)
	return nil
}
