package mssql

import (
	"fmt"
	"net/url"
	"path"
	"strings"
)

// Filter selects the captured tables: "schema.table" patterns where *
// matches any run of characters (path.Match syntax), e.g. "dbo.*" or
// "*.orders". Matching ignores case, as SQL Server's default collations
// do.
type Filter struct {
	patterns []string
}

// NewFilter checks and returns a filter. A pattern without a dot is a
// whole schema; no patterns at all match every table.
func NewFilter(patterns []string) (*Filter, error) {
	f := &Filter{}
	for _, p := range patterns {
		p = strings.ToLower(strings.TrimSpace(p))
		if p == "" {
			continue
		}
		if !strings.Contains(p, ".") {
			p += ".*"
		}
		if _, err := path.Match(p, "x.y"); err != nil {
			return nil, fmt.Errorf("%w: bad table pattern %q: %v", ErrConfig, p, err)
		}
		f.patterns = append(f.patterns, p)
	}
	return f, nil
}

// Match reports whether schema.table is captured.
func (f *Filter) Match(schema, table string) bool {
	if len(f.patterns) == 0 {
		return true
	}
	name := strings.ToLower(schema + "." + table)
	for _, p := range f.patterns {
		if ok, _ := path.Match(p, name); ok {
			return true
		}
	}
	return false
}

// String lists the patterns.
func (f *Filter) String() string {
	if len(f.patterns) == 0 {
		return "*.*"
	}
	return strings.Join(f.patterns, ",")
}

// checkURL checks a sqlserver:// URL and returns its database, which must
// be given: CDC is enabled per database.
func checkURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("%w: bad SQL Server URL: %v", ErrConfig, err)
	}
	if u.Scheme != "sqlserver" {
		return "", fmt.Errorf("%w: SQL Server URL must start with sqlserver://", ErrConfig)
	}
	if u.Host == "" {
		return "", fmt.Errorf("%w: SQL Server URL has no host", ErrConfig)
	}
	db := u.Query().Get("database")
	if db == "" {
		return "", fmt.Errorf("%w: SQL Server URL has no database (sqlserver://USER:PASSWORD@HOST:1433?database=DB)", ErrConfig)
	}
	return db, nil
}

// Redact returns the URL without its password, for logs.
func Redact(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "sqlserver://(unparsable)"
	}
	if u.User != nil {
		if _, ok := u.User.Password(); ok {
			u.User = url.UserPassword(u.User.Username(), "xxxxx")
		}
	}
	q := u.Query()
	if q.Has("password") {
		q.Set("password", "xxxxx")
		u.RawQuery = q.Encode()
	}
	return u.String()
}
