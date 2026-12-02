package mssql

import (
	"database/sql"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Vympel87/curntvalv/internal/fsm"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

// Postgres type OIDs the SQL Server types are written as (design D39), as
// for MySQL (D35): the rest of curntValv knows Postgres types.
const (
	oidBool        = 16
	oidBytea       = 17
	oidInt8        = 20
	oidInt2        = 21
	oidInt4        = 23
	oidText        = 25
	oidFloat4      = 700
	oidFloat8      = 701
	oidDate        = 1082
	oidTime        = 1083
	oidTimestamp   = 1114
	oidTimestampTZ = 1184
	oidNumeric     = 1700
	oidUUID        = 2950
)

// replicaIdentityFull: the change tables hold the whole old row of an
// update and a delete ('all update old'), like REPLICA IDENTITY FULL.
const replicaIdentityFull = 'f'

// column is how one captured column is converted.
type column struct {
	name     string
	typ      string // SQL Server type, lower case: "int", "nvarchar", ...
	length   int64  // character or byte length; -1 for (max)
	prec     int64
	scale    int64
	hasPrec  bool
	hasLen   bool
	sourceTy string // the type as written in DDL, for Column.source_type
}

// newColumn describes a column from the result set of a change function.
func newColumn(ct *sql.ColumnType) column {
	c := column{name: ct.Name(), typ: strings.ToLower(ct.DatabaseTypeName())}
	if n, ok := ct.Length(); ok {
		c.length, c.hasLen = n, true
	}
	if p, s, ok := ct.DecimalSize(); ok {
		c.prec, c.scale, c.hasPrec = p, s, true
	}
	c.sourceTy = c.ddl()
	return c
}

// ddl writes the type as DDL would.
func (c column) ddl() string {
	switch c.typ {
	case "decimal", "numeric":
		if c.hasPrec {
			return fmt.Sprintf("%s(%d,%d)", c.typ, c.prec, c.scale)
		}
	case "char", "varchar", "binary", "varbinary", "nchar", "nvarchar":
		if c.hasLen {
			return c.typ + lengthSuffix(c.length)
		}
	case "datetime2", "time", "datetimeoffset":
		if c.hasPrec && c.scale != 7 {
			return fmt.Sprintf("%s(%d)", c.typ, c.scale)
		}
	}
	return c.typ
}

func lengthSuffix(n int64) string {
	if n <= 0 || n > 8000 { // (max) has no length; others have at most 8000
		return "(max)"
	}
	return fmt.Sprintf("(%d)", n)
}

// pgType returns the Postgres type the column is written as and its type
// modifier.
func (c column) pgType() (oid uint32, mod int32) {
	switch c.typ {
	case "bit":
		return oidBool, -1
	case "tinyint", "smallint":
		return oidInt2, -1
	case "int":
		return oidInt4, -1
	case "bigint":
		return oidInt8, -1
	case "decimal", "numeric":
		if c.hasPrec {
			return oidNumeric, numericMod(int(c.prec), int(c.scale))
		}
		return oidNumeric, -1
	case "money":
		return oidNumeric, numericMod(19, 4)
	case "smallmoney":
		return oidNumeric, numericMod(10, 4)
	case "real":
		return oidFloat4, -1
	case "float":
		return oidFloat8, -1
	case "date":
		return oidDate, -1
	case "time":
		return oidTime, -1
	case "datetime", "datetime2", "smalldatetime":
		return oidTimestamp, -1
	case "datetimeoffset":
		return oidTimestampTZ, -1
	case "uniqueidentifier":
		return oidUUID, -1
	case "char", "varchar", "nchar", "nvarchar", "text", "ntext", "xml", "sysname":
		return oidText, -1
	}
	// binary, varbinary, image, rowversion, and the CLR types (geometry,
	// geography, hierarchyid) as the bytes SQL Server stores.
	return oidBytea, -1
}

// numericMod is Postgres' type modifier of numeric(p, s).
func numericMod(p, s int) int32 { return int32(p<<16|s) + 4 }

func null() *pb.Value { return &pb.Value{Kind: pb.ValueKind_VALUE_KIND_NULL} }

func text(s string) *pb.Value {
	return &pb.Value{Kind: pb.ValueKind_VALUE_KIND_TEXT, Data: []byte(s)}
}

// Postgres text forms of the temporal types, in microseconds: SQL Server's
// 100 ns digit is dropped (design D39).
const (
	layoutDate      = "2006-01-02"
	layoutTime      = "15:04:05.999999"
	layoutTimestamp = "2006-01-02 15:04:05.999999"
)

// value converts one value the driver scanned to Postgres text format.
func (c column) value(v any) (*pb.Value, error) {
	if v == nil {
		return null(), nil
	}
	switch x := v.(type) {
	case bool:
		if x {
			return text("t"), nil
		}
		return text("f"), nil
	case int64:
		return text(strconv.FormatInt(x, 10)), nil
	case float32:
		return text(strconv.FormatFloat(float64(x), 'g', -1, 32)), nil
	case float64:
		if c.typ == "real" {
			return text(strconv.FormatFloat(x, 'g', -1, 32)), nil
		}
		return text(strconv.FormatFloat(x, 'g', -1, 64)), nil
	case string:
		if oid, _ := c.pgType(); oid == oidBytea {
			return text(`\x` + hex.EncodeToString([]byte(x))), nil
		}
		return text(x), nil
	case time.Time:
		return text(c.temporal(x)), nil
	case []byte:
		switch oid, _ := c.pgType(); oid {
		case oidNumeric:
			return text(string(x)), nil
		case oidUUID:
			u, err := uuidText(x)
			if err != nil {
				return nil, err
			}
			return text(u), nil
		case oidBytea:
			return text(`\x` + hex.EncodeToString(x)), nil
		}
		return text(string(x)), nil
	}
	return nil, fmt.Errorf("%w: value %T for SQL Server type %s", ErrProtocol, v, c.typ)
}

// temporal formats a date or time value; the driver gives the wall clock
// in UTC for types without an offset.
func (c column) temporal(t time.Time) string {
	t = t.Truncate(time.Microsecond)
	switch c.typ {
	case "date":
		return t.Format(layoutDate)
	case "time":
		return t.Format(layoutTime)
	case "datetimeoffset":
		return t.UTC().Format(layoutTimestamp) + "+00"
	}
	return t.Format(layoutTimestamp)
}

// uuidText converts a uniqueidentifier, whose first three groups SQL
// Server stores little-endian, to its usual text form.
func uuidText(b []byte) (string, error) {
	if len(b) != 16 {
		return "", fmt.Errorf("%w: uniqueidentifier of %d bytes", ErrProtocol, len(b))
	}
	u := []byte{b[3], b[2], b[1], b[0], b[5], b[4], b[7], b[6]}
	u = append(u, b[8:]...)
	h := hex.EncodeToString(u)
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:], nil
}

// table is a capture instance's columns as one schema.
type table struct {
	schema *pb.Schema
	cols   []column
}

// newTable builds the schema of a capture instance from the captured
// columns of a change function's result and the instance's key columns.
func newTable(namespace, name string, cols []column, keys []string) *table {
	key := map[string]bool{}
	for _, k := range keys {
		key[strings.ToLower(k)] = true
	}
	t := &table{
		schema: &pb.Schema{Namespace: namespace, Name: name, ReplicaIdentity: replicaIdentityFull},
		cols:   cols,
	}
	for _, c := range cols {
		oid, mod := c.pgType()
		t.schema.Columns = append(t.schema.Columns, &pb.Column{
			Name: c.name, TypeOid: oid, TypeModifier: mod, Key: key[strings.ToLower(c.name)], SourceType: c.sourceTy,
		})
	}
	t.schema.Id = fsm.SchemaID(t.schema)
	return t
}

// row converts the captured values of one change row.
func (t *table) row(vals []any) (*pb.Row, error) {
	if len(vals) != len(t.cols) {
		return nil, fmt.Errorf("%w: row of %d values for %d columns of %s.%s", ErrProtocol,
			len(vals), len(t.cols), t.schema.GetNamespace(), t.schema.GetName())
	}
	r := &pb.Row{Values: make([]*pb.Value, len(vals))}
	for i, v := range vals {
		pv, err := t.cols[i].value(v)
		if err != nil {
			return nil, fmt.Errorf("column %s of %s.%s: %w", t.cols[i].name,
				t.schema.GetNamespace(), t.schema.GetName(), err)
		}
		r.Values[i] = pv
	}
	return r, nil
}
