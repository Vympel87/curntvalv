package mysql

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/url"
	"path"
	"strconv"
	"strings"
)

// Filter selects the captured tables: "db.table" patterns where * matches
// any run of characters (path.Match syntax), e.g. "shop.*" or "*.orders".
type Filter struct {
	patterns []string
}

// NewFilter checks and returns a filter. A pattern without a dot is a
// whole database.
func NewFilter(patterns []string) (*Filter, error) {
	f := &Filter{}
	for _, p := range patterns {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if !strings.Contains(p, ".") {
			p += ".*"
		}
		if _, err := path.Match(p, "x.y"); err != nil {
			return nil, fmt.Errorf("mysql: bad table pattern %q: %w", p, err)
		}
		f.patterns = append(f.patterns, p)
	}
	if len(f.patterns) == 0 {
		return nil, fmt.Errorf("mysql: no tables to capture (a database in the URL, or table patterns)")
	}
	return f, nil
}

// Match reports whether db.table is captured. MySQL's own databases never
// are.
func (f *Filter) Match(db, table string) bool {
	switch strings.ToLower(db) {
	case "mysql", "sys", "information_schema", "performance_schema":
		return false
	}
	for _, p := range f.patterns {
		if ok, _ := path.Match(p, db+"."+table); ok {
			return true
		}
	}
	return false
}

// String lists the patterns.
func (f *Filter) String() string { return strings.Join(f.patterns, ",") }

// conn is what a MySQL URL says about how to connect.
type conn struct {
	addr, user, password, db string
	host                     string
	port                     uint16
	tls                      *tls.Config // nil: plain connection
}

// parseURL parses mysql://user:password@host:port/database?tls=MODE, where
// MODE is false (default), true (verify the server's certificate) or
// skip-verify.
func parseURL(raw string) (conn, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return conn{}, fmt.Errorf("%w: bad URL: %v", ErrConfig, err)
	}
	if u.Scheme != "mysql" {
		return conn{}, fmt.Errorf("%w: URL must start with mysql://", ErrConfig)
	}
	c := conn{host: u.Hostname(), user: u.User.Username(), db: strings.TrimPrefix(u.Path, "/")}
	c.password, _ = u.User.Password()
	if c.host == "" {
		return conn{}, fmt.Errorf("%w: URL has no host", ErrConfig)
	}
	port := 3306
	if p := u.Port(); p != "" {
		if port, err = strconv.Atoi(p); err != nil || port <= 0 || port > 65535 {
			return conn{}, fmt.Errorf("%w: bad port %q", ErrConfig, p)
		}
	}
	c.port = uint16(port)
	c.addr = net.JoinHostPort(c.host, strconv.Itoa(port))
	switch mode := u.Query().Get("tls"); mode {
	case "", "false":
	case "true":
		c.tls = &tls.Config{ServerName: c.host, MinVersion: tls.VersionTLS12}
	case "skip-verify":
		c.tls = &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12} //nolint:gosec // asked for
	default:
		return conn{}, fmt.Errorf("%w: tls=%q, want true, skip-verify or false", ErrConfig, mode)
	}
	return c, nil
}

// Redact returns the URL without its password, for logs and errors.
func Redact(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.User == nil {
		return raw
	}
	if _, ok := u.User.Password(); ok {
		u.User = url.UserPassword(u.User.Username(), "xxxxx")
	}
	return u.String()
}
