package main

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	mssqldb "github.com/microsoft/go-mssqldb"

	"github.com/Vympel87/curntvalv/internal/event"
	"github.com/Vympel87/curntvalv/internal/gtid"
)

// msFixture is a database of its own on the test SQL Server
// (CURNTVALV_TEST_MSSQL_URL), with change data capture on, dropped when the
// test ends.
type msFixture struct {
	t     *testing.T
	url   string // of the database
	name  string
	admin *sql.DB
	db    *sql.DB
}

func msOpen(t *testing.T, raw string) *sql.DB {
	t.Helper()
	c, err := mssqldb.NewConnector(raw)
	if err != nil {
		t.Fatal(err)
	}
	return sql.OpenDB(c)
}

func msWithDatabase(raw, db string) string {
	u, _ := url.Parse(raw)
	q := u.Query()
	q.Set("database", db)
	u.RawQuery = q.Encode()
	return u.String()
}

func newMsFixture(t *testing.T, tables ...string) *msFixture {
	t.Helper()
	raw := os.Getenv("CURNTVALV_TEST_MSSQL_URL")
	if raw == "" {
		t.Skip("CURNTVALV_TEST_MSSQL_URL not set; run `make test-mssql`")
	}
	f := &msFixture{t: t, admin: msOpen(t, msWithDatabase(raw, "master")),
		name: fmt.Sprintf("e2e_%d", time.Now().UnixNano()%1_000_000_000)}
	if _, err := f.admin.Exec("CREATE DATABASE " + f.name); err != nil {
		t.Fatal(err)
	}
	f.url = msWithDatabase(raw, f.name)
	f.db = msOpen(t, f.url)
	t.Cleanup(func() {
		f.db.Close()
		f.admin.Exec("ALTER DATABASE " + f.name + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
		f.admin.Exec("DROP DATABASE " + f.name)
		f.admin.Close()
	})
	f.exec("EXEC sys.sp_cdc_enable_db")
	f.exec("EXEC sys.sp_cdc_add_job @job_type = N'capture', @pollinginterval = 1")
	for _, ddl := range tables {
		f.exec(ddl)
		name := strings.Fields(ddl)[2] // CREATE TABLE dbo.x (...)
		name = strings.TrimSuffix(name[strings.Index(name, ".")+1:], "(")
		f.exec("EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = @p1, @role_name = NULL", name)
	}
	return f
}

func (f *msFixture) exec(q string, args ...any) {
	f.t.Helper()
	if _, err := f.db.Exec(q, args...); err != nil {
		f.t.Fatalf("%s: %v", q, err)
	}
}

func (f *msFixture) env() []string { return []string{"CURNTVALV_MSSQL_URL=" + f.url} }

// TestEndToEndMSSQLNoLossNoDuplicates is TestEndToEndPostgresNoLossNoDuplicates
// for the SQL Server source (design D39): numbered rows in transactions of
// varying size while the leader is killed three times; the log and a
// subscriber must each have every row exactly once, in commit order.
func TestEndToEndMSSQLNoLossNoDuplicates(t *testing.T) {
	f := newMsFixture(t, "CREATE TABLE dbo.rows_t (id int PRIMARY KEY)")
	c := newE2EWith(t, f.env(), "--snapshot-entries", "50")
	sub := c.subscribe("--table", "dbo.rows_t")
	waitE2E(t, "ingest", 180*time.Second, func() bool { return c.logCount("ingest started") >= 1 })

	const rows = 1500
	writer := make(chan error, 1)
	go func() {
		for next, size := 1, 1; next <= rows; next += size {
			size = 1 + next%37 // 1..37 rows per transaction
			last := min(next+size-1, rows)
			if _, err := f.db.Exec("INSERT INTO dbo.rows_t SELECT value FROM GENERATE_SERIES(@p1, @p2)", next, last); err != nil {
				writer <- err
				return
			}
			size = last - next + 1
			time.Sleep(5 * time.Millisecond)
		}
		writer <- nil
	}()
	for range 3 {
		time.Sleep(time.Second)
		l := c.leader()
		c.kill(l)
		time.Sleep(500 * time.Millisecond)
		c.start(l)
	}
	if err := <-writer; err != nil {
		t.Fatal(err)
	}

	var events []event.JSON
	waitE2E(t, "all rows in the log", 120*time.Second, func() bool {
		events = c.readLog()
		return len(events) >= rows
	})
	time.Sleep(2 * time.Second) // anything extra (a duplicate) would show up now
	events = c.readLog()
	seen := map[string]int{}
	txs := map[string]string{} // commit LSN -> lsn
	lastLSN := ""
	var lastIdx uint64
	for _, e := range events {
		id, _ := e.After["id"].(string)
		seen[id]++
		if gtid.FlavorOf(e.GTID) != gtid.MSSQL || !gtid.ValidGTID(e.GTID) {
			t.Fatalf("event without a commit LSN: %+v", e)
		}
		if l, ok := txs[e.GTID]; ok && l != e.LSN {
			t.Fatalf("transaction %s stored at %s and %s", e.GTID, l, e.LSN)
		}
		txs[e.GTID] = e.LSN
		if e.Index < lastIdx || (e.LSN != lastLSN && lsnLess(e.LSN, lastLSN)) {
			t.Fatalf("transactions out of order at index %d (%s after %s)", e.Index, e.LSN, lastLSN)
		}
		lastIdx, lastLSN = e.Index, e.LSN
	}
	for i := 1; i <= rows; i++ {
		if seen[fmt.Sprint(i)] != 1 {
			t.Fatalf("row %d stored %d times", i, seen[fmt.Sprint(i)])
		}
	}
	if len(events) != rows {
		t.Fatalf("%d events for %d rows", len(events), rows)
	}
	var ids map[string]string
	waitE2E(t, "subscriber to have every row", 60*time.Second, func() bool {
		ids, _ = sub.ids()
		return len(ids) >= rows
	})
	distinct := map[string]bool{}
	for _, row := range ids {
		distinct[row] = true
	}
	if len(ids) != rows || len(distinct) != rows {
		t.Fatalf("subscriber: %d event ids for %d distinct rows; want %d", len(ids), len(distinct), rows)
	}
	if status := c.mustCLI("status"); !strings.Contains(status, "SOURCE sqlserver: running") {
		t.Fatalf("status:\n%s", status)
	}
	if n := c.logCount("ingest started"); n < 4 {
		t.Fatalf("ingest started %d times; expected a takeover after every kill", n)
	}
}

// TestEndToEndMSSQLClickHouseMirror: a typed mirror table follows a SQL
// Server table (design D39) through inserts, updates, deletes, key changes
// and a leader kill.
func TestEndToEndMSSQLClickHouseMirror(t *testing.T) {
	chURL := os.Getenv("CURNTVALV_TEST_CH_URL")
	if chURL == "" {
		t.Skip("CURNTVALV_TEST_CH_URL not set; run `make test-ext`")
	}
	f := newMsFixture(t, "CREATE TABLE dbo.items (id int PRIMARY KEY, price decimal(10,2), at datetime2(3), u uniqueidentifier, name nvarchar(20))")
	prefix := f.name + "_"
	c := newE2EWith(t, f.env(), "--sink", "name=mirror,type=clickhouse,url="+chURL+",mode=mirror,table=dbo.items,into="+prefix+"{table}")
	u, _ := url.Parse(chURL)
	base := u.String()
	mirror := "default.`" + prefix + "items`"
	t.Cleanup(func() { chQuery(t, base, "DROP TABLE IF EXISTS "+mirror) })
	waitE2E(t, "ingest", 180*time.Second, func() bool { return c.logCount("ingest started") >= 1 })

	f.exec("INSERT INTO dbo.items SELECT value, value * 1.25, '2026-11-30 10:00:00.125', NEWID(), CONCAT(N'item', value) FROM GENERATE_SERIES(1, 50)")
	f.exec("INSERT INTO dbo.items VALUES (2147483647, NULL, NULL, NULL, N'max')")
	c.kill(c.leader())
	f.exec("UPDATE dbo.items SET price = 99.99, name = N'changed' WHERE id % 10 = 3")
	f.exec("DELETE FROM dbo.items WHERE id % 9 = 0")
	f.exec("UPDATE dbo.items SET id = id + 1000 WHERE id BETWEEN 20 AND 22")

	var want []string
	rows, err := f.db.Query(`SELECT id, COALESCE(CAST(price AS varchar(20)), '\N'),
		COALESCE(FORMAT(at, 'yyyy-MM-dd HH:mm:ss.fff') + '000', '\N'), COALESCE(LOWER(CAST(u AS char(36))), '\N'), name FROM dbo.items`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id, price, at, uid, name string
		if err := rows.Scan(&id, &price, &at, &uid, &name); err != nil {
			t.Fatal(err)
		}
		want = append(want, strings.Join([]string{id, price, at, uid, name}, "\t"))
	}
	rows.Close()
	sort.Strings(want)
	q := "SELECT id, ifNull(toDecimalString(price, 2), '\\\\N'), ifNull(toString(at), '\\\\N'), ifNull(toString(u), '\\\\N'), name FROM " +
		mirror + " FINAL FORMAT TSVRaw"
	var got []string
	deadline := time.Now().Add(120 * time.Second)
	for {
		if chQuery(t, base, "EXISTS TABLE "+mirror) == "1" {
			got = strings.Split(chQuery(t, base, q), "\n")
			sort.Strings(got)
			if fmt.Sprint(got) == fmt.Sprint(want) {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("mirror differs from the table:\n%s", diffLines(want, got))
		}
		time.Sleep(500 * time.Millisecond)
	}
	types := chQuery(t, base, "SELECT groupArray(type) FROM (SELECT type FROM system.columns WHERE database = 'default' AND table = '"+
		prefix+"items' AND name IN ('id', 'price', 'at', 'u') ORDER BY position)")
	if !strings.Contains(types, "Int32") || !strings.Contains(types, "Decimal(10, 2)") || !strings.Contains(types, "DateTime64(6") ||
		!strings.Contains(types, "UUID") {
		t.Fatalf("mirror column types %s", types)
	}
}

// TestEndToEndMSSQLBackfill: rows that existed before the cluster reach a
// subscriber through `curntvalv backfill start` (design D40), each exactly
// once, also when the leader is killed halfway.
func TestEndToEndMSSQLBackfill(t *testing.T) {
	f := newMsFixture(t, "CREATE TABLE dbo.rows_t (id int PRIMARY KEY)",
		"CREATE TABLE dbo.curntvalv_watermark (id tinyint PRIMARY KEY, mark varchar(64) NOT NULL)")
	const before = 20_000
	f.exec(fmt.Sprintf("INSERT INTO dbo.rows_t SELECT value FROM GENERATE_SERIES(1, %d)", before))
	c := newE2EWith(t, f.env())
	sub := c.subscribe("--table", "dbo.rows_t")
	waitE2E(t, "ingest", 180*time.Second, func() bool { return c.logCount("ingest started") >= 1 })

	if _, err := c.cli("backfill", "start", "nope"); err == nil || !strings.Contains(err.Error(), "no capture instance") {
		t.Fatalf("unknown table: %v", err)
	}
	out := c.mustCLI("backfill", "start", "rows_t") // in dbo
	if !strings.Contains(out, "backfill started") || !strings.Contains(out, "dbo.rows_t") {
		t.Fatalf("start output: %s", out)
	}
	waitE2E(t, "backfill progress", 120*time.Second, func() bool { _, n := c.backfillStatus("dbo.rows_t"); return n >= 2000 })
	if state, n := c.backfillStatus("dbo.rows_t"); state != "running" {
		t.Fatalf("backfill %s with %d rows before the kill; make the table larger", state, n)
	}
	c.kill(c.leader())
	f.exec("INSERT INTO dbo.rows_t VALUES (@p1)", before+1)
	waitE2E(t, "backfill done", 240*time.Second, func() bool { s, _ := c.backfillStatus("dbo.rows_t"); return s == "done" })
	_, stored := c.backfillStatus("dbo.rows_t")
	if stored < before || stored > before+1 {
		t.Fatalf("backfill stored %d rows, want %d or %d", stored, before, before+1)
	}
	waitE2E(t, "subscriber has the backfill", 60*time.Second, func() bool {
		return strings.Count(sub.out.String(), `"op":"backfill"`) >= stored
	})
	seen := map[int]bool{}
	for _, m := range backfillRowRe.FindAllStringSubmatch(sub.out.String(), -1) {
		id, _ := strconv.Atoi(m[1])
		if seen[id] {
			t.Fatalf("row %d backfilled twice", id)
		}
		seen[id] = true
	}
	for id := 1; id <= before; id++ {
		if !seen[id] {
			t.Fatalf("row %d not backfilled", id)
		}
	}
}
