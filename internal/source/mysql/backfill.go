package mysql

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gm "github.com/go-mysql-org/go-mysql/mysql"
	"google.golang.org/protobuf/proto"

	"github.com/Vympel87/curntvalv/internal/fsm"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
	"github.com/Vympel87/curntvalv/internal/raft"
)

// Backfill (design D36): rows that existed before capture began are read
// from the tables in primary key order, one chunk at a time, between
// watermarks (window.go), and stored in the log as OP_BACKFILL events.

var (
	// ErrBackfillTable means a table cannot be backfilled: it does not
	// exist, is not captured, has no primary key or a key column of a type
	// that does not sort like it compares; or the server is not set up.
	ErrBackfillTable = errors.New("mysql: cannot backfill")
	// ErrNoBackfill means a cancel named a table without a pending backfill.
	ErrNoBackfill = errors.New("mysql: no pending backfill")
)

// DefaultWatermarkTable is the name of the watermark table in the URL's
// database unless Config.WatermarkTable says otherwise.
const DefaultWatermarkTable = "curntvalv_watermark"

// quoteIdent quotes a MySQL identifier.
func quoteIdent(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }

// lit is a string literal that needs no escaping, whatever sql_mode says.
func lit(s string) string { return "CONVERT(X'" + hex.EncodeToString([]byte(s)) + "' USING utf8mb4)" }

// splitTable splits "db.table"; a name without a database is in defaultDB.
func splitTable(name, defaultDB string) (db, table string) {
	if db, table, ok := strings.Cut(name, "."); ok {
		return db, table
	}
	return defaultDB, name
}

// bfTable is what a backfill needs to know about a table.
type bfTable struct {
	*table
	db, name string
	keys     []int // indexes of the primary key columns, in key order
}

func (t bfTable) qualified() string { return t.db + "." + t.name }

// loadTable reads a table's definition from information_schema and builds
// the schema the binlog's TABLE_MAP event gives (newTable), so a backfilled
// row and the same row from the stream have the same schema id and values.
func loadTable(c *client.Conn, db, name string) (bfTable, error) {
	t := bfTable{db: db, name: name}
	r, err := c.Execute(`SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA = ` +
		lit(db) + ` AND TABLE_NAME = ` + lit(name))
	if err != nil {
		return t, fmt.Errorf("mysql: look up table %s.%s: %w", db, name, err)
	}
	if r.RowNumber() == 0 {
		return t, fmt.Errorf("%w %s.%s: no such table", ErrBackfillTable, db, name)
	}
	t.db, _ = r.GetString(0, 0)
	t.name, _ = r.GetString(0, 1)
	if typ, _ := r.GetString(0, 2); typ != "BASE TABLE" {
		return t, fmt.Errorf("%w %s: not a base table (%s)", ErrBackfillTable, t.qualified(), typ)
	}
	r, err = c.Execute(`SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE, DATETIME_PRECISION,
		CHARACTER_SET_NAME, CHARACTER_OCTET_LENGTH FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ` + lit(t.db) + ` AND TABLE_NAME = ` + lit(t.name) +
		` ORDER BY ORDINAL_POSITION`)
	if err != nil {
		return t, fmt.Errorf("mysql: read columns of %s: %w", t.qualified(), err)
	}
	var names []string
	var cols []column
	for i := range r.RowNumber() {
		name, _ := r.GetString(i, 0)
		dataType, _ := r.GetString(i, 1)
		colType, _ := r.GetString(i, 2)
		prec, _ := r.GetInt(i, 3)
		scale, _ := r.GetInt(i, 4)
		dtp, _ := r.GetInt(i, 5)
		charset, _ := r.GetString(i, 6)
		octets, _ := r.GetInt(i, 7)
		c, err := infoColumn(dataType, colType, prec, scale, dtp, charset)
		if dataType == "binary" {
			c.padTo = int(octets)
		}
		if err != nil {
			return t, fmt.Errorf("%w %s: column %s: %v", ErrBackfillTable, t.qualified(), name, err)
		}
		names, cols = append(names, name), append(cols, c)
	}
	r, err = c.Execute(`SELECT COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ` + lit(t.db) +
		` AND TABLE_NAME = ` + lit(t.name) + ` AND INDEX_NAME = 'PRIMARY' ORDER BY SEQ_IN_INDEX`)
	if err != nil {
		return t, fmt.Errorf("mysql: read primary key of %s: %w", t.qualified(), err)
	}
	key := map[int]bool{}
	for i := range r.RowNumber() {
		k, _ := r.GetString(i, 0)
		j := slices.Index(names, k)
		if j < 0 {
			return t, fmt.Errorf("%w %s: primary key column %s not found", ErrBackfillTable, t.qualified(), k)
		}
		switch cols[j].realType {
		case gm.MYSQL_TYPE_ENUM, gm.MYSQL_TYPE_SET, gm.MYSQL_TYPE_FLOAT, gm.MYSQL_TYPE_DOUBLE, gm.MYSQL_TYPE_JSON,
			gm.MYSQL_TYPE_GEOMETRY, gm.MYSQL_TYPE_BIT, gm.MYSQL_TYPE_VECTOR:
			return t, fmt.Errorf("%w %s: primary key column %s has a type backfill cannot page by", ErrBackfillTable, t.qualified(), k)
		}
		t.keys, key[j] = append(t.keys, j), true
	}
	if len(t.keys) == 0 {
		return t, fmt.Errorf("%w %s: no primary key", ErrBackfillTable, t.qualified())
	}
	t.table = &table{
		schema: &pb.Schema{Namespace: t.db, Name: t.name, ReplicaIdentity: replicaIdentityFull},
		cols:   cols,
	}
	for i, c := range cols {
		oid, mod, typ := c.pgType()
		t.schema.Columns = append(t.schema.Columns, &pb.Column{Name: names[i], TypeOid: oid, TypeModifier: mod, Key: key[i], SourceType: typ})
	}
	t.schema.Id = fsm.SchemaID(t.schema)
	return t, nil
}

// infoColumn is the column a TABLE_MAP event describes, from
// information_schema.COLUMNS.
func infoColumn(dataType, colType string, prec, scale, dtp int64, charset string) (column, error) {
	c := column{unsigned: strings.Contains(colType, " unsigned"), binary: charset == "" || charset == "binary", latin1: charset == "latin1"}
	switch dataType {
	case "tinyint":
		c.realType = gm.MYSQL_TYPE_TINY
	case "smallint":
		c.realType = gm.MYSQL_TYPE_SHORT
	case "mediumint":
		c.realType = gm.MYSQL_TYPE_INT24
	case "int", "integer":
		c.realType = gm.MYSQL_TYPE_LONG
	case "bigint":
		c.realType = gm.MYSQL_TYPE_LONGLONG
	case "decimal", "numeric":
		c.realType, c.meta = gm.MYSQL_TYPE_NEWDECIMAL, uint16(prec<<8|scale)
	case "float":
		c.realType = gm.MYSQL_TYPE_FLOAT
	case "double", "real":
		c.realType = gm.MYSQL_TYPE_DOUBLE
	case "bit":
		c.realType, c.bits = gm.MYSQL_TYPE_BIT, int(prec)
		c.meta = uint16(prec/8)<<8 | uint16(prec%8)
	case "year":
		c.realType = gm.MYSQL_TYPE_YEAR
	case "date":
		c.realType = gm.MYSQL_TYPE_DATE
	case "time":
		c.realType, c.meta = gm.MYSQL_TYPE_TIME2, uint16(dtp)
	case "datetime":
		c.realType, c.meta = gm.MYSQL_TYPE_DATETIME2, uint16(dtp)
	case "timestamp":
		c.realType, c.meta = gm.MYSQL_TYPE_TIMESTAMP2, uint16(dtp)
	case "json":
		c.realType = gm.MYSQL_TYPE_JSON
	case "enum":
		c.realType, c.enum = gm.MYSQL_TYPE_ENUM, parseList(colType)
	case "set":
		c.realType, c.set = gm.MYSQL_TYPE_SET, parseList(colType)
	case "char", "binary":
		c.realType = gm.MYSQL_TYPE_STRING
	case "varchar", "varbinary":
		c.realType = gm.MYSQL_TYPE_VARCHAR
	case "tinytext", "text", "mediumtext", "longtext", "tinyblob", "blob", "mediumblob", "longblob":
		c.realType = gm.MYSQL_TYPE_BLOB
	case "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon",
		"geometrycollection", "geomcollection":
		c.realType = gm.MYSQL_TYPE_GEOMETRY
	case "vector":
		c.realType = gm.MYSQL_TYPE_VECTOR
	default:
		return c, fmt.Errorf("type %s is not supported", dataType)
	}
	switch c.realType {
	case gm.MYSQL_TYPE_STRING, gm.MYSQL_TYPE_VARCHAR, gm.MYSQL_TYPE_BLOB:
	default:
		c.binary, c.latin1 = false, false // only strings have a character set
	}
	return c, nil
}

// parseList returns the values of enum('a','b') or set(...).
func parseList(colType string) []string {
	i := strings.IndexByte(colType, '(')
	if i < 0 || !strings.HasSuffix(colType, ")") {
		return nil
	}
	s := colType[i+1 : len(colType)-1]
	var out []string
	for len(s) > 0 && s[0] == '\'' {
		var b strings.Builder
		j := 1
		for j < len(s) {
			if s[j] == '\'' {
				if j+1 < len(s) && s[j+1] == '\'' {
					b.WriteByte('\'')
					j += 2
					continue
				}
				break
			}
			b.WriteByte(s[j])
			j++
		}
		out = append(out, b.String())
		s = strings.TrimPrefix(s[min(j+1, len(s)):], ",")
	}
	return out
}

// sqlValue converts a value of the text protocol to the Go value the binlog
// decoder gives for the column, and then like a binlog value.
func (c column) sqlValue(fv gm.FieldValue) (*pb.Value, error) {
	v := fv.Value()
	if v == nil {
		return null(), nil
	}
	b, isBytes := v.([]byte)
	switch c.realType {
	case gm.MYSQL_TYPE_ENUM, gm.MYSQL_TYPE_SET:
		if isBytes {
			return text(string(b)), nil // the text, where the binlog has a number
		}
	case gm.MYSQL_TYPE_BIT:
		if isBytes {
			var n uint64
			for _, x := range b {
				n = n<<8 | uint64(x)
			}
			v = int64(n)
		}
	case gm.MYSQL_TYPE_FLOAT:
		if f, ok := v.(float64); ok {
			v = float32(f)
		}
	case gm.MYSQL_TYPE_JSON:
	default:
		if isBytes {
			v = string(b)
		}
	}
	return c.value(v)
}

// keyText is the MySQL text of a key value, as stored in last_key.
func keyText(fv gm.FieldValue) []byte {
	switch v := fv.Value().(type) {
	case int64:
		return strconv.AppendInt(nil, v, 10)
	case uint64:
		return strconv.AppendUint(nil, v, 10)
	case []byte:
		return slices.Clone(v)
	}
	return nil
}

// keyLiteral is the SQL literal of a stored key value of column c.
func keyLiteral(c column, v []byte) (string, error) {
	switch c.realType {
	case gm.MYSQL_TYPE_TINY, gm.MYSQL_TYPE_SHORT, gm.MYSQL_TYPE_INT24, gm.MYSQL_TYPE_LONG, gm.MYSQL_TYPE_LONGLONG, gm.MYSQL_TYPE_YEAR:
		if _, err := strconv.ParseInt(string(v), 10, 64); err != nil {
			if _, err := strconv.ParseUint(string(v), 10, 64); err != nil {
				return "", fmt.Errorf("%w: stored key %q is not a number", ErrProtocol, v)
			}
		}
		return string(v), nil
	}
	if c.binary {
		return "X'" + hex.EncodeToString(v) + "'", nil
	}
	return lit(string(v)), nil
}

// readChunk reads the rows after afterKey in primary key order, at most
// limits.MaxEvents rows and about limits.MaxBytes, in a consistent snapshot
// taken now. done means there are no more rows.
func readChunk(c *client.Conn, t bfTable, afterKey [][]byte, limits Limits) (rows []*pb.Row, keys []string, lastKey [][]byte, done bool, err error) {
	cols := make([]string, len(t.schema.GetColumns()))
	for i, col := range t.schema.GetColumns() {
		cols[i] = quoteIdent(col.GetName())
	}
	keyCols := make([]string, len(t.keys))
	for i, k := range t.keys {
		keyCols[i] = cols[k]
	}
	where := ""
	if len(afterKey) > 0 {
		if len(afterKey) != len(t.keys) {
			return nil, nil, nil, false, fmt.Errorf("%w: stored key has %d values for %d key columns", ErrProtocol, len(afterKey), len(t.keys))
		}
		vals := make([]string, len(afterKey))
		for i, v := range afterKey {
			if vals[i], err = keyLiteral(t.cols[t.keys[i]], v); err != nil {
				return nil, nil, nil, false, err
			}
		}
		where = fmt.Sprintf(" WHERE (%s) > (%s)", strings.Join(keyCols, ", "), strings.Join(vals, ", "))
	}
	sql := fmt.Sprintf("SELECT %s FROM %s.%s%s ORDER BY %s LIMIT %d", strings.Join(cols, ", "),
		quoteIdent(t.db), quoteIdent(t.name), where, strings.Join(keyCols, ", "), limits.MaxEvents)
	// A snapshot taken after the low watermark committed shows every
	// transaction before it in the binlog: with binlog_order_commits, InnoDB
	// commits in binlog order (design D36).
	if _, err := c.Execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"); err != nil {
		return nil, nil, nil, false, fmt.Errorf("mysql: read %s: %w", t.qualified(), err)
	}
	defer c.Execute("ROLLBACK")
	r, err := c.Execute(sql)
	if err != nil {
		return nil, nil, nil, false, fmt.Errorf("mysql: read %s: %w", t.qualified(), err)
	}
	defer r.Close()
	size, full := 0, false
	for i := range r.RowNumber() {
		vals := r.Values[i]
		if len(vals) != len(cols) {
			return nil, nil, nil, false, fmt.Errorf("mysql: read %s: %d columns, want %d", t.qualified(), len(vals), len(cols))
		}
		row := &pb.Row{Values: make([]*pb.Value, len(vals))}
		for j, fv := range vals {
			if row.Values[j], err = t.cols[j].sqlValue(fv); err != nil {
				return nil, nil, nil, false, fmt.Errorf("mysql: read %s: column %s: %w", t.qualified(), t.schema.GetColumns()[j].GetName(), err)
			}
		}
		k, ok := rowKey(t.schema, row)
		if !ok {
			return nil, nil, nil, false, fmt.Errorf("%w %s: a key value is NULL or binary", ErrBackfillTable, t.qualified())
		}
		lastKey = make([][]byte, len(t.keys))
		for j, kc := range t.keys {
			lastKey[j] = keyText(vals[kc])
		}
		rows, keys = append(rows, row), append(keys, k)
		size += proto.Size(row)
		if size >= limits.MaxBytes {
			full = true
			break
		}
	}
	return rows, keys, lastKey, !full && len(rows) < limits.MaxEvents, nil
}

func newNonce() string {
	b := make([]byte, 12)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// writeWatermark sets the watermark table's single row to mark, in a
// transaction of its own.
func (s *Source) writeWatermark(c *client.Conn, mark string) error {
	db, name := splitTable(s.watermark, "")
	q := fmt.Sprintf("INSERT INTO %s.%s (id, mark) VALUES (1, '%s') ON DUPLICATE KEY UPDATE mark = '%s'",
		quoteIdent(db), quoteIdent(name), mark, mark)
	if _, err := c.Execute(q); err != nil {
		return fmt.Errorf("mysql: write backfill watermark to %s: %w", s.watermark, err)
	}
	return nil
}

// prepareBackfill sets up a connection for backfills: the session settings
// the chunks are read with, the server check, and the watermark table.
func (s *Source) prepareBackfill(c *client.Conn) error {
	for _, q := range []string{"SET NAMES utf8mb4", "SET SESSION time_zone = '+00:00'",
		"SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"} {
		if _, err := c.Execute(q); err != nil {
			return fmt.Errorf("mysql: %s: %w", q, err)
		}
	}
	r, err := c.Execute("SELECT @@version")
	if err != nil {
		return fmt.Errorf("mysql: read the server version: %w", err)
	}
	// MariaDB always commits in binlog order (commit_ordered, design D38);
	// MySQL does with binlog_order_commits.
	if v, _ := r.GetString(0, 0); !strings.Contains(strings.ToLower(v), "mariadb") {
		if r, err = c.Execute("SELECT @@binlog_order_commits"); err != nil {
			return fmt.Errorf("mysql: read binlog_order_commits: %w", err)
		}
		if on, _ := r.GetInt(0, 0); on != 1 {
			return fmt.Errorf("%w: binlog_order_commits is off (SET PERSIST binlog_order_commits = ON)", ErrBackfillTable)
		}
	}
	if s.watermark == "" {
		return fmt.Errorf("%w: no watermark table: give a database in the URL or --mysql-watermark-table DB.TABLE", ErrBackfillTable)
	}
	db, name := splitTable(s.watermark, "")
	r, err = c.Execute("SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = " + lit(db) + " AND TABLE_NAME = " + lit(name))
	if err != nil {
		return fmt.Errorf("mysql: look up the watermark table: %w", err)
	}
	if r.RowNumber() > 0 {
		return nil // creating it needs a privilege an existing table does not
	}
	q := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.%s (id tinyint unsigned PRIMARY KEY, mark varchar(64) NOT NULL)",
		quoteIdent(db), quoteIdent(name))
	if _, err := c.Execute(q); err != nil {
		return fmt.Errorf("%w: create the watermark table %s (or create it and grant INSERT, UPDATE on it): %v",
			ErrBackfillTable, s.watermark, err)
	}
	return nil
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

// permanent reports MySQL errors that reading the table again will not
// fix: missing objects or privileges, unknown columns.
func permanent(err error) bool {
	var me *gm.MyError
	if !errors.As(err, &me) {
		return false
	}
	switch me.Code {
	case gm.ER_NO_SUCH_TABLE, gm.ER_TABLEACCESS_DENIED_ERROR, gm.ER_COLUMNACCESS_DENIED_ERROR, gm.ER_BAD_FIELD_ERROR,
		gm.ER_DBACCESS_DENIED_ERROR, gm.ER_BAD_DB_ERROR:
		return true
	}
	return false
}

// runBackfills runs pending backfills while the stream session lasts. It
// has its own connection and reconnects after errors, so a backfill problem
// never stops ingest.
func (s *Source) runBackfills(ctx context.Context, w *window, term uint64) {
	backoff := time.Second
	for ctx.Err() == nil {
		err := s.backfillConn(ctx, w, term)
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

func (s *Source) backfillConn(ctx context.Context, w *window, term uint64) error {
	var c *client.Conn
	defer func() {
		if c != nil {
			c.Close()
		}
	}()
	limits := s.cfg.Limits.withDefaults()
	retries := 0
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
		if c == nil {
			var err error
			if c, err = s.connect(ctx); err != nil {
				return err
			}
			if err := s.prepareBackfill(c); err != nil {
				if errors.Is(err, ErrBackfillTable) {
					return s.failBackfill(ctx, term, bf, err)
				}
				return err
			}
		}
		db, name := splitTable(bf.GetTable(), "")
		t, err := loadTable(c, db, name)
		if err == nil {
			var why string
			why, err = s.backfillChunk(ctx, c, w, t, bf, limits)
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
func (s *Source) backfillChunk(ctx context.Context, c *client.Conn, w *window, t bfTable, bf *pb.Backfill, limits Limits) (string, error) {
	ch := &chunk{nonce: newNonce(), table: bf.GetTable(), id: bf.GetId(), afterKey: bf.GetLastKey()}
	w.begin(ch)
	defer w.abandon(ch)
	if err := s.writeWatermark(c, "low "+ch.nonce); err != nil {
		return "", err
	}
	rows, keys, lastKey, done, err := readChunk(c, t, ch.afterKey, limits)
	if err != nil {
		return "", err
	}
	w.fill(ch, t.schema, rows, keys, lastKey, done)
	if err := s.writeWatermark(c, "high "+ch.nonce); err != nil {
		return "", err
	}
	// The stream reaches the high watermark sooner or later: it is in the
	// binlog. Until then (the stream may be behind) there is nothing to do.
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

// checkTable loads a table for a backfill command and checks it is
// captured.
func (s *Source) checkTable(c *client.Conn, name string) (bfTable, error) {
	db, table := splitTable(name, s.conn.db)
	if db == "" {
		return bfTable{}, fmt.Errorf("%w %s: give the table as DB.TABLE", ErrBackfillTable, name)
	}
	t, err := loadTable(c, db, table)
	if err != nil {
		return t, err
	}
	if !s.capture.Match(t.db, t.name) || t.qualified() == s.watermark {
		return t, fmt.Errorf("%w %s: not captured (--mysql-tables %s)", ErrBackfillTable, t.qualified(), s.capture)
	}
	return t, nil
}

// StartBackfill queues tables for a backfill (design D36) and returns the
// index of the command and the tables as "db.table". Every table must
// exist, be captured and have a primary key. Leader only.
func (s *Source) StartBackfill(ctx context.Context, tables []string) (uint64, []string, error) {
	if len(tables) == 0 {
		return 0, nil, fmt.Errorf("%w: no tables given", ErrBackfillTable)
	}
	term, err := s.leaderTerm(ctx)
	if err != nil {
		return 0, nil, err
	}
	c, err := s.connect(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer c.Close()
	if err := s.prepareBackfill(c); err != nil {
		return 0, nil, err
	}
	var names []string
	for _, name := range tables {
		t, err := s.checkTable(c, name)
		if err != nil {
			return 0, nil, err
		}
		if !slices.Contains(names, t.qualified()) {
			names = append(names, t.qualified())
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
// "db.table", or by name alone if only one pending backfill has it. Leader
// only.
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

// queueInitial starts a backfill of every captured base table with a
// primary key, for a cluster that just stored its start position
// (Config.BackfillInitial).
func (s *Source) queueInitial(ctx context.Context, c *client.Conn, term uint64) error {
	if !s.cfg.BackfillInitial || len(s.state.Backfills()) > 0 {
		return nil
	}
	r, err := c.Execute(`SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE'
		AND TABLE_SCHEMA NOT IN ('mysql', 'sys', 'information_schema', 'performance_schema') ORDER BY TABLE_SCHEMA, TABLE_NAME`)
	if err != nil {
		return fmt.Errorf("mysql: list tables: %w", err)
	}
	var names []string
	for i := range r.RowNumber() {
		db, _ := r.GetString(i, 0)
		name, _ := r.GetString(i, 1)
		if !s.capture.Match(db, name) || db+"."+name == s.watermark {
			continue
		}
		t, err := loadTable(c, db, name)
		if errors.Is(err, ErrBackfillTable) {
			s.log.Warn("initial backfill skips a table", "err", err)
			continue
		}
		if err != nil {
			return err
		}
		names = append(names, t.qualified())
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
