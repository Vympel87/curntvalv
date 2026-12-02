package main

import (
	"context"

	"github.com/Vympel87/curntvalv/internal/server"
	mssqlsource "github.com/Vympel87/curntvalv/internal/source/mssql"
	mysqlsource "github.com/Vympel87/curntvalv/internal/source/mysql"
	pgsource "github.com/Vympel87/curntvalv/internal/source/pg"
)

// changeSource is the database a node captures changes from: Postgres or
// MySQL (design D35) or SQL Server (D39). Only the leader's runs.
type changeSource interface {
	server.Source
	Run(ctx context.Context) error
	Health() (state, lastErr string)
	counts() (batches, transactions, events uint64)
	kind() string
}

type pgSource struct{ *pgsource.Source }

func (pgSource) kind() string { return "postgres" }

func (s pgSource) counts() (uint64, uint64, uint64) {
	st := s.Stats()
	return st.Batches, st.Transactions, st.Events
}

type mysqlSource struct{ *mysqlsource.Source }

func (s mysqlSource) kind() string { return s.Flavor() }

func (s mysqlSource) counts() (uint64, uint64, uint64) {
	st := s.Stats()
	return st.Batches, st.Transactions, st.Events
}

type mssqlSource struct{ *mssqlsource.Source }

func (s mssqlSource) kind() string { return s.Flavor() }

func (s mssqlSource) counts() (uint64, uint64, uint64) {
	st := s.Stats()
	return st.Batches, st.Transactions, st.Events
}

// sourceKind names the configured source for the start-up log.
func sourceKind(cfg serverConfig) string {
	switch {
	case cfg.pg.URL != "":
		return "postgres"
	case cfg.mysql.URL != "":
		return "mysql"
	case cfg.mssql.URL != "":
		return "sqlserver"
	}
	return "none"
}
