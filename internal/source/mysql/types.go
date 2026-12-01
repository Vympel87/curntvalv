package mysql

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	gm "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"github.com/Vympel87/curntvalv/internal/fsm"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

// Postgres type OIDs the MySQL types are written as (design D35): the rest
// of curntValv (JSON form, filters, ClickHouse mirror, Meilisearch) knows
// Postgres types, so MySQL values are converted once, here.
const (
	oidBytea       = 17
	oidInt8        = 20
	oidInt2        = 21
	oidInt4        = 23
	oidText        = 25
	oidFloat4      = 700
	oidFloat8      = 701
	oidDate        = 1082
	oidTimestamp   = 1114
	oidTimestampTZ = 1184
	oidInterval    = 1186
	oidVarbit      = 1562
	oidNumeric     = 1700
	oidJSONB       = 3802
)

// replicaIdentityFull: with binlog_row_image=FULL MySQL logs every column of
// the old row, like REPLICA IDENTITY FULL in Postgres.
const replicaIdentityFull = 'f'

// Collation ids of the character sets whose bytes are not UTF-8.
const collationBinary = 63

// column is how one MySQL column is converted.
type column struct {
	realType byte // MySQL type, ENUM and SET resolved
	meta     uint16
	unsigned bool
	binary   bool     // binary string: bytea
	latin1   bool     // latin1 text, converted to UTF-8
	enum     []string // ENUM values, 1-based in the binlog
	set      []string // SET members, bit i = set[i]
	bits     int      // BIT width
	// padTo is the length of a BINARY(n) column: the binlog leaves out the
	// trailing zero bytes MySQL pads its values with.
	padTo int
}

// table is a captured table as the binlog describes it.
type table struct {
	schema *pb.Schema
	cols   []column
}

// latin1 collation ids (character set latin1).
var latin1Collations = map[uint64]bool{5: true, 8: true, 15: true, 31: true, 47: true, 48: true, 49: true, 94: true}

// newTable builds the schema of a table from its TABLE_MAP event. It needs
// binlog_row_metadata=FULL for the column names and the primary key.
func newTable(tm *replication.TableMapEvent) (*table, error) {
	names := tm.ColumnNameString()
	if len(names) != int(tm.ColumnCount) {
		return nil, fmt.Errorf("%w: the binlog has no column names for %s.%s (SET GLOBAL binlog_row_metadata = FULL)",
			ErrConfig, tm.Schema, tm.Table)
	}
	unsigned := tm.UnsignedMap()
	collations := tm.CollationMap()
	enums := tm.EnumStrValueMap()
	sets := tm.SetStrValueMap()
	key := map[int]bool{}
	for _, i := range tm.PrimaryKey {
		key[int(i)] = true
	}
	t := &table{
		schema: &pb.Schema{Namespace: string(tm.Schema), Name: string(tm.Table), ReplicaIdentity: replicaIdentityFull},
		cols:   make([]column, tm.ColumnCount),
	}
	for i := range int(tm.ColumnCount) {
		c := column{realType: tm.ColumnType[i], meta: tm.ColumnMeta[i], unsigned: unsigned[i]}
		if c.realType == gm.MYSQL_TYPE_STRING && c.meta >= 256 {
			if rt := byte(c.meta >> 8); rt == gm.MYSQL_TYPE_ENUM || rt == gm.MYSQL_TYPE_SET {
				c.realType = rt
			}
		}
		if coll, ok := collations[i]; ok {
			c.binary = coll == collationBinary
			c.latin1 = latin1Collations[coll]
		}
		c.enum, c.set = enums[i], sets[i]
		if c.realType == gm.MYSQL_TYPE_BIT {
			c.bits = int(c.meta>>8)*8 + int(c.meta&0xff)
		}
		if c.realType == gm.MYSQL_TYPE_STRING && c.binary {
			c.padTo = stringLength(c.meta)
		}
		oid, mod, typ := c.pgType()
		t.schema.Columns = append(t.schema.Columns, &pb.Column{
			Name: names[i], TypeOid: oid, TypeModifier: mod, Key: key[i], SourceType: typ,
		})
		t.cols[i] = c
	}
	t.schema.Id = fsm.SchemaID(t.schema)
	return t, nil
}

// stringLength is the length in bytes of a CHAR or BINARY column from its
// TABLE_MAP metadata (as MySQL's log_event.cc decodes it).
func stringLength(meta uint16) int {
	if meta < 256 {
		return int(meta)
	}
	b0, b1 := uint16(meta>>8), uint16(meta&0xff)
	if b0&0x30 != 0x30 {
		return int(b1 | ((b0&0x30)^0x30)<<4)
	}
	return int(b1)
}

// fsp is the fractional seconds precision of a temporal type's metadata.
func (c column) fsp() string {
	if c.meta > 0 && c.meta <= 6 {
		return fmt.Sprintf("(%d)", c.meta)
	}
	return ""
}

// pgType returns the Postgres type the column is written as, its type
// modifier, and the MySQL type as far as the binlog tells it.
func (c column) pgType() (oid uint32, mod int32, mysqlType string) {
	u := ""
	if c.unsigned {
		u = " unsigned"
	}
	switch c.realType {
	case gm.MYSQL_TYPE_TINY:
		return oidInt2, -1, "tinyint" + u
	case gm.MYSQL_TYPE_SHORT:
		if c.unsigned {
			return oidInt4, -1, "smallint unsigned"
		}
		return oidInt2, -1, "smallint"
	case gm.MYSQL_TYPE_INT24:
		return oidInt4, -1, "mediumint" + u
	case gm.MYSQL_TYPE_LONG:
		if c.unsigned {
			return oidInt8, -1, "int unsigned"
		}
		return oidInt4, -1, "int"
	case gm.MYSQL_TYPE_LONGLONG:
		if c.unsigned {
			return oidNumeric, numericMod(20, 0), "bigint unsigned"
		}
		return oidInt8, -1, "bigint"
	case gm.MYSQL_TYPE_NEWDECIMAL:
		p, s := int(c.meta>>8), int(c.meta&0xff)
		return oidNumeric, numericMod(p, s), fmt.Sprintf("decimal(%d,%d)%s", p, s, u)
	case gm.MYSQL_TYPE_FLOAT:
		return oidFloat4, -1, "float" + u
	case gm.MYSQL_TYPE_DOUBLE:
		return oidFloat8, -1, "double" + u
	case gm.MYSQL_TYPE_BIT:
		return oidVarbit, int32(c.bits), fmt.Sprintf("bit(%d)", c.bits)
	case gm.MYSQL_TYPE_YEAR:
		return oidInt2, -1, "year"
	case gm.MYSQL_TYPE_DATE, gm.MYSQL_TYPE_NEWDATE:
		return oidDate, -1, "date"
	case gm.MYSQL_TYPE_TIME, gm.MYSQL_TYPE_TIME2:
		return oidInterval, -1, "time" + c.fsp()
	case gm.MYSQL_TYPE_DATETIME, gm.MYSQL_TYPE_DATETIME2:
		return oidTimestamp, -1, "datetime" + c.fsp()
	case gm.MYSQL_TYPE_TIMESTAMP, gm.MYSQL_TYPE_TIMESTAMP2:
		return oidTimestampTZ, -1, "timestamp" + c.fsp()
	case gm.MYSQL_TYPE_JSON:
		return oidJSONB, -1, "json"
	case gm.MYSQL_TYPE_ENUM:
		return oidText, -1, "enum"
	case gm.MYSQL_TYPE_SET:
		return oidText, -1, "set"
	case gm.MYSQL_TYPE_GEOMETRY:
		return oidBytea, -1, "geometry"
	case gm.MYSQL_TYPE_VECTOR:
		return oidBytea, -1, "vector"
	case gm.MYSQL_TYPE_BLOB:
		if c.binary {
			return oidBytea, -1, "blob"
		}
		return oidText, -1, "text"
	case gm.MYSQL_TYPE_VARCHAR, gm.MYSQL_TYPE_VAR_STRING:
		if c.binary {
			return oidBytea, -1, "varbinary"
		}
		return oidText, -1, "varchar"
	case gm.MYSQL_TYPE_STRING:
		if c.binary {
			return oidBytea, -1, "binary"
		}
		return oidText, -1, "char"
	}
	return oidText, -1, fmt.Sprintf("type %d", c.realType)
}

// numericMod is Postgres' type modifier of numeric(p, s).
func numericMod(p, s int) int32 { return int32(p<<16|s) + 4 }

func null() *pb.Value { return &pb.Value{Kind: pb.ValueKind_VALUE_KIND_NULL} }

func text(s string) *pb.Value {
	return &pb.Value{Kind: pb.ValueKind_VALUE_KIND_TEXT, Data: []byte(s)}
}

// value converts one decoded binlog value to Postgres text format.
func (c column) value(v any) (*pb.Value, error) {
	if v == nil {
		return null(), nil
	}
	switch c.realType {
	case gm.MYSQL_TYPE_ENUM:
		i, ok := v.(int64)
		if !ok {
			break
		}
		if i == 0 || int(i) > len(c.enum) {
			return text(""), nil // MySQL's error value of an ENUM
		}
		return text(c.enum[i-1]), nil
	case gm.MYSQL_TYPE_SET:
		n, ok := v.(int64)
		if !ok {
			break
		}
		var parts []string
		for m := uint64(n); m != 0; m &= m - 1 {
			if i := bits.TrailingZeros64(m); i < len(c.set) {
				parts = append(parts, c.set[i])
			}
		}
		return text(strings.Join(parts, ",")), nil
	case gm.MYSQL_TYPE_BIT:
		n, ok := v.(int64)
		if !ok {
			break
		}
		s := strconv.FormatUint(uint64(n), 2)
		if len(s) < c.bits {
			s = strings.Repeat("0", c.bits-len(s)) + s
		}
		return text(s), nil
	case gm.MYSQL_TYPE_DATE, gm.MYSQL_TYPE_NEWDATE, gm.MYSQL_TYPE_DATETIME, gm.MYSQL_TYPE_DATETIME2:
		s, ok := v.(string)
		if !ok {
			break
		}
		if zeroDate(s) {
			return null(), nil // 0000-00-00 has no Postgres form
		}
		return text(s), nil
	case gm.MYSQL_TYPE_TIMESTAMP, gm.MYSQL_TYPE_TIMESTAMP2:
		s, ok := v.(string)
		if !ok {
			break
		}
		if zeroDate(s) {
			return null(), nil
		}
		return text(s + "+00"), nil // decoded in UTC
	case gm.MYSQL_TYPE_JSON:
		switch j := v.(type) {
		case []byte:
			if len(j) == 0 {
				return text("null"), nil
			}
			// Without insignificant spaces, so the binlog's and a SELECT's
			// forms are the same; keys stay in MySQL's order.
			var b bytes.Buffer
			if err := json.Compact(&b, j); err != nil {
				return nil, fmt.Errorf("%w: JSON value: %v", ErrProtocol, err)
			}
			return text(b.String()), nil
		case *replication.JsonDiff:
			return nil, fmt.Errorf("%w: partial JSON update in the binlog (SET GLOBAL binlog_row_value_options = '')", ErrConfig)
		}
	}
	switch x := v.(type) {
	case int8:
		return text(strconv.FormatInt(int64(x), 10)), nil
	case int16:
		return text(strconv.FormatInt(int64(x), 10)), nil
	case int32:
		return text(strconv.FormatInt(int64(x), 10)), nil
	case int64:
		return text(strconv.FormatInt(x, 10)), nil
	case int:
		return text(strconv.Itoa(x)), nil
	case uint8:
		return text(strconv.FormatUint(uint64(x), 10)), nil
	case uint16:
		return text(strconv.FormatUint(uint64(x), 10)), nil
	case uint32:
		return text(strconv.FormatUint(uint64(x), 10)), nil
	case uint64:
		return text(strconv.FormatUint(x, 10)), nil
	case float32:
		return text(strconv.FormatFloat(float64(x), 'g', -1, 32)), nil
	case float64:
		return text(strconv.FormatFloat(x, 'g', -1, 64)), nil
	case string:
		return c.bytes([]byte(x)), nil
	case []byte:
		return c.bytes(x), nil
	}
	return nil, fmt.Errorf("%w: value %T for MySQL type %d", ErrProtocol, v, c.realType)
}

// bytes converts a string or binary value: bytea in Postgres' hex format,
// or text.
func (c column) bytes(b []byte) *pb.Value {
	if oid, _, _ := c.pgType(); oid == oidBytea {
		if len(b) < c.padTo {
			b = append(slices.Clone(b), make([]byte, c.padTo-len(b))...)
		}
		return text(`\x` + hex.EncodeToString(b))
	}
	if c.latin1 && !utf8.Valid(b) {
		r := make([]rune, len(b))
		for i, x := range b {
			r[i] = rune(x)
		}
		return text(string(r))
	}
	return &pb.Value{Kind: pb.ValueKind_VALUE_KIND_TEXT, Data: append([]byte(nil), b...)}
}

// zeroDate reports MySQL's zero dates (0000-00-00, or a zero month or day),
// which Postgres cannot hold.
func zeroDate(s string) bool {
	return len(s) >= 10 && (s[:4] == "0000" || s[5:7] == "00" || s[8:10] == "00")
}

// row converts the values of one row image.
func (t *table) row(vals []any) (*pb.Row, error) {
	if len(vals) != len(t.cols) {
		return nil, fmt.Errorf("%w: row of %d values for %d columns of %s.%s", ErrProtocol,
			len(vals), len(t.cols), t.schema.GetNamespace(), t.schema.GetName())
	}
	r := &pb.Row{Values: make([]*pb.Value, len(vals))}
	for i, v := range vals {
		pv, err := t.cols[i].value(v)
		if err != nil {
			return nil, fmt.Errorf("column %s of %s.%s: %w", t.schema.GetColumns()[i].GetName(),
				t.schema.GetNamespace(), t.schema.GetName(), err)
		}
		r.Values[i] = pv
	}
	return r, nil
}
