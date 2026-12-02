.PHONY: test build baseline bench proto test-pg pg-up pg-down test-mysql mysql-up mysql-down test-mariadb mariadb-up mariadb-down test-mssql mssql-up mssql-down test-ch ch-up ch-down test-sinks sinks-up sinks-down test-ext chaos failover-up failover-down test-failover test-upgrade

test:
	go vet ./...
	go test -race -count=1 ./...

build:
	go build -o bin/curntvalv ./cmd/curntvalv

# Benchmarks (docs/BENCHMARKS.md): Go benchmarks of the hot paths, then a
# 3-node cluster with fsync reading from Postgres and delivering to a local
# webhook. BENCH_ROWS rows in large transactions, BENCH_SINGLE one-row
# transactions; BENCH_OUT=FILE also writes the table to FILE.
BENCH_ROWS ?= 200000
BENCH_SINGLE ?= 5000
bench: pg-up
	go test -run '^$$' -bench . -benchtime 2s ./internal/...
	CURNTVALV_BENCH=1 CURNTVALV_BENCH_ROWS=$(BENCH_ROWS) CURNTVALV_BENCH_SINGLE=$(BENCH_SINGLE) CURNTVALV_BENCH_OUT=$(BENCH_OUT) \
		CURNTVALV_TEST_PG_URL='$(PG_TEST_URL)' go test -v -count=1 -timeout 30m -run 'TestBenchmark$$' ./cmd/curntvalv/

# Records new public surface in compat/ and writes missing on-disk fixtures
# (design D34). It never removes a line or rewrites a fixture.
baseline:
	CURNTVALV_UPDATE_BASELINE=1 go test -count=1 -run 'Compat|FormatFixtures' ./...

# Regenerates internal/pb from proto/. Needs buf, protoc-gen-go and
# protoc-gen-go-grpc on PATH (see docs/DESIGN.md D10 for versions).
proto:
	buf lint
	buf generate

# Tests that need Postgres read CURNTVALV_TEST_PG_URL and are skipped without
# it. test-pg starts a throwaway Postgres 17 in Docker and runs everything.
PG_TEST_URL ?= postgres://postgres:postgres@127.0.0.1:55432/postgres?sslmode=disable

pg-up:
	@docker inspect curntvalv-test-pg >/dev/null 2>&1 || docker run -d --name curntvalv-test-pg \
		-p 127.0.0.1:55432:5432 -e POSTGRES_PASSWORD=postgres postgres:17 \
		-c wal_level=logical -c max_replication_slots=20 -c max_wal_senders=20
	@until docker exec curntvalv-test-pg pg_isready -U postgres >/dev/null 2>&1; do sleep 1; done

pg-down:
	docker rm -f curntvalv-test-pg

test-pg: pg-up
	CURNTVALV_TEST_PG_URL='$(PG_TEST_URL)' $(MAKE) test

# Tests that need MySQL read CURNTVALV_TEST_MYSQL_URL and are skipped
# without it. test-mysql starts a throwaway MySQL 8.4 with GTIDs and full
# row metadata (design D35).
MYSQL_TEST_URL ?= mysql://root:curntvalv@127.0.0.1:53306/

mysql-up:
	@docker inspect curntvalv-test-mysql >/dev/null 2>&1 || docker run -d --name curntvalv-test-mysql \
		-p 127.0.0.1:53306:3306 -e MYSQL_ROOT_PASSWORD=curntvalv mysql:8.4 \
		--gtid-mode=ON --enforce-gtid-consistency=ON --binlog-row-metadata=FULL
	@until docker exec curntvalv-test-mysql mysql -uroot -pcurntvalv -h127.0.0.1 -e 'SELECT 1' >/dev/null 2>&1; do sleep 1; done

mysql-down:
	docker rm -f curntvalv-test-mysql

test-mysql: mysql-up
	CURNTVALV_TEST_MYSQL_URL='$(MYSQL_TEST_URL)' $(MAKE) test

# The MySQL tests again, against MariaDB 11.4 (design D38): same variable,
# another server.
MARIADB_TEST_URL ?= mysql://root:curntvalv@127.0.0.1:53307/

mariadb-up:
	@docker inspect curntvalv-test-mariadb >/dev/null 2>&1 || docker run -d --name curntvalv-test-mariadb \
		-p 127.0.0.1:53307:3306 -e MARIADB_ROOT_PASSWORD=curntvalv mariadb:11.4 \
		--log-bin --server-id=1 --binlog-format=ROW --binlog-row-metadata=FULL --gtid-strict-mode=ON
	@until docker exec curntvalv-test-mariadb mariadb -uroot -pcurntvalv -h127.0.0.1 -e 'SELECT 1' >/dev/null 2>&1; do sleep 1; done

mariadb-down:
	docker rm -f curntvalv-test-mariadb

test-mariadb: mariadb-up
	CURNTVALV_TEST_MYSQL_URL='$(MARIADB_TEST_URL)' go test -race -count=1 ./internal/source/mysql/
	CURNTVALV_TEST_MYSQL_URL='$(MARIADB_TEST_URL)' go test -count=1 -run 'MySQL' ./cmd/curntvalv/

# Tests that need SQL Server read CURNTVALV_TEST_MSSQL_URL (a sysadmin
# login: the tests create databases and enable change data capture) and are
# skipped without it. test-mssql starts a throwaway SQL Server 2022 with SQL
# Server Agent (design D39); on arm64 Docker runs the amd64 image emulated.
MSSQL_TEST_URL ?= sqlserver://sa:Curntvalv-1@127.0.0.1:51433?database=master&encrypt=disable

mssql-up:
	@docker inspect curntvalv-test-mssql >/dev/null 2>&1 || docker run -d --name curntvalv-test-mssql --platform linux/amd64 \
		-p 127.0.0.1:51433:1433 -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD=Curntvalv-1 -e MSSQL_AGENT_ENABLED=true \
		-e MSSQL_PID=Developer mcr.microsoft.com/mssql/server:2022-latest
	@until docker exec curntvalv-test-mssql /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P Curntvalv-1 -Q 'SELECT 1' >/dev/null 2>&1; do sleep 1; done

mssql-down:
	docker rm -f curntvalv-test-mssql

test-mssql: mssql-up
	CURNTVALV_TEST_MSSQL_URL='$(MSSQL_TEST_URL)' go test -race -count=1 ./internal/source/mssql/
	CURNTVALV_TEST_MSSQL_URL='$(MSSQL_TEST_URL)' go test -count=1 -run MSSQL ./cmd/curntvalv/

# Tests that need ClickHouse read CURNTVALV_TEST_CH_URL and are skipped
# without it. test-ch starts a throwaway ClickHouse in Docker.
CH_TEST_URL ?= http://default:curntvalv@127.0.0.1:58123

ch-up:
	@docker inspect curntvalv-test-ch >/dev/null 2>&1 || docker run -d --name curntvalv-test-ch \
		-p 127.0.0.1:58123:8123 -e CLICKHOUSE_PASSWORD=curntvalv --ulimit nofile=262144:262144 \
		clickhouse/clickhouse-server:25.8
	@until curl -sf '$(CH_TEST_URL)/?query=SELECT%201' >/dev/null; do sleep 1; done

ch-down:
	docker rm -f curntvalv-test-ch

test-ch: ch-up
	CURNTVALV_TEST_CH_URL='$(CH_TEST_URL)' $(MAKE) test

# Tests of the NATS, Redis, Meilisearch and Kafka sinks read
# CURNTVALV_TEST_NATS_URL, _REDIS_URL, _MEILI_URL and _KAFKA_URL and are
# skipped without them. test-sinks starts the four in Docker.
NATS_TEST_URL ?= nats://127.0.0.1:54222
REDIS_TEST_URL ?= redis://127.0.0.1:56379
MEILI_TEST_URL ?= http://:curntvalv-test-key@127.0.0.1:57700
KAFKA_TEST_URL ?= kafka://127.0.0.1:59092
S3_TEST_ENDPOINT ?= http://127.0.0.1:58333
SINKS_ENV = CURNTVALV_TEST_NATS_URL='$(NATS_TEST_URL)' CURNTVALV_TEST_REDIS_URL='$(REDIS_TEST_URL)' \
	CURNTVALV_TEST_MEILI_URL='$(MEILI_TEST_URL)' CURNTVALV_TEST_KAFKA_URL='$(KAFKA_TEST_URL)' \
	CURNTVALV_TEST_S3_ENDPOINT='$(S3_TEST_ENDPOINT)'

sinks-up:
	@docker inspect curntvalv-test-nats >/dev/null 2>&1 || docker run -d --name curntvalv-test-nats \
		-p 127.0.0.1:54222:4222 nats:2.10 -js
	@docker inspect curntvalv-test-redis >/dev/null 2>&1 || docker run -d --name curntvalv-test-redis \
		-p 127.0.0.1:56379:6379 redis:7.4
	@docker inspect curntvalv-test-meili >/dev/null 2>&1 || docker run -d --name curntvalv-test-meili \
		-p 127.0.0.1:57700:7700 -e MEILI_MASTER_KEY=curntvalv-test-key -e MEILI_NO_ANALYTICS=true getmeili/meilisearch:v1.11
	@docker inspect curntvalv-test-kafka >/dev/null 2>&1 || docker run -d --name curntvalv-test-kafka \
		-p 127.0.0.1:59092:9092 -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
		-e KAFKA_LISTENERS=PLAINTEXT://:9092,BROKER://:9094,CONTROLLER://:9093 \
		-e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:59092,BROKER://localhost:9094 -e KAFKA_INTER_BROKER_LISTENER_NAME=BROKER \
		-e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT \
		-e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
		-e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
		-e KAFKA_NUM_PARTITIONS=3 apache/kafka:3.9.1
	@docker inspect curntvalv-test-s3 >/dev/null 2>&1 || docker run -d --name curntvalv-test-s3 -p 127.0.0.1:58333:8333 \
		-v $(CURDIR)/internal/sink/testdata/s3.json:/etc/s3.json:ro chrislusf/seaweedfs:3.80 server -s3 -s3.config=/etc/s3.json -dir=/data
	@until docker exec curntvalv-test-redis redis-cli ping >/dev/null 2>&1; do sleep 1; done
	@until docker exec curntvalv-test-s3 sh -c "echo 's3.bucket.create -name curntvalv-test' | weed shell" 2>&1 | grep -qE 'created bucket|already exists'; do sleep 1; done
	@until docker logs curntvalv-test-kafka 2>&1 | grep -q 'Kafka Server started'; do sleep 1; done
	@until curl -sf http://127.0.0.1:57700/health >/dev/null; do sleep 1; done

sinks-down:
	docker rm -f curntvalv-test-nats curntvalv-test-redis curntvalv-test-meili curntvalv-test-kafka curntvalv-test-s3

test-sinks: sinks-up
	$(SINKS_ENV) $(MAKE) test

# Everything, with Postgres, MySQL, SQL Server, ClickHouse and the other sink targets.
test-ext: pg-up mysql-up mssql-up ch-up sinks-up
	CURNTVALV_TEST_PG_URL='$(PG_TEST_URL)' CURNTVALV_TEST_MYSQL_URL='$(MYSQL_TEST_URL)' CURNTVALV_TEST_MSSQL_URL='$(MSSQL_TEST_URL)' \
		CURNTVALV_TEST_CH_URL='$(CH_TEST_URL)' \
		$(SINKS_ENV) $(MAKE) test

# Random fault injection against a real cluster and Postgres (design §5).
# CHAOS_SEED=N repeats a run's fault schedule; CI runs it nightly for 30
# minutes (.github/workflows/chaos.yml).
CHAOS_TIME ?= 2m
CHAOS_TIMEOUT ?= 3h
chaos: pg-up
	CURNTVALV_TEST_PG_URL='$(PG_TEST_URL)' CURNTVALV_CHAOS='$(CHAOS_TIME)' CURNTVALV_CHAOS_SEED='$(CHAOS_SEED)' \
		go test -count=1 -timeout $(CHAOS_TIMEOUT) -run 'TestChaos$$' -v ./cmd/curntvalv/

# Postgres failover (design D7): a Postgres 17 primary and a streaming
# standby that syncs failover slots. A promotion cannot be undone, so every
# scenario gets a fresh pair.
FO_PRIMARY_URL ?= postgres://postgres:postgres@127.0.0.1:55442/postgres?sslmode=disable
FO_STANDBY_URL ?= postgres://postgres:postgres@127.0.0.1:55443/postgres?sslmode=disable
FO_PG = -c wal_level=logical -c max_replication_slots=20 -c max_wal_senders=20 -c hot_standby_feedback=on
FO_SCENARIOS ?= Safe Diverged HeldBack

failover-up: failover-down
	docker network create curntvalv-fo >/dev/null
	docker run -d --name curntvalv-fo-primary --network curntvalv-fo -p 127.0.0.1:55442:5432 \
		-e POSTGRES_PASSWORD=postgres postgres:17 $(FO_PG) >/dev/null
	@# The entrypoint's first server only listens on a socket; wait for TCP.
	@until docker exec curntvalv-fo-primary psql -h 127.0.0.1 -U postgres -c 'SELECT 1' >/dev/null 2>&1; do sleep 1; done
	docker exec curntvalv-fo-primary bash -c 'echo "host replication all all scram-sha-256" >> "$$PGDATA/pg_hba.conf"'
	docker exec curntvalv-fo-primary psql -q -U postgres -c "SELECT pg_reload_conf()" \
		-c "SELECT pg_create_physical_replication_slot('standby1')" >/dev/null
	docker run -d --name curntvalv-fo-standby --network curntvalv-fo -p 127.0.0.1:55443:5432 \
		--entrypoint bash postgres:17 -c 'set -e; mkdir -p "$$PGDATA"; chown postgres "$$PGDATA"; chmod 700 "$$PGDATA"; \
		gosu postgres pg_basebackup -d "host=curntvalv-fo-primary user=postgres password=postgres dbname=postgres" \
			-D "$$PGDATA" -R -S standby1 -X stream; \
		exec gosu postgres postgres $(FO_PG) -c sync_replication_slots=on' >/dev/null
	@until docker exec curntvalv-fo-standby psql -h 127.0.0.1 -U postgres -c 'SELECT 1' >/dev/null 2>&1; do sleep 1; done

failover-down:
	@docker rm -f curntvalv-fo-primary curntvalv-fo-standby >/dev/null 2>&1 || true
	@docker network rm curntvalv-fo >/dev/null 2>&1 || true

test-failover:
	@for s in $(FO_SCENARIOS); do \
		$(MAKE) --no-print-directory failover-up && \
		CURNTVALV_TEST_PG_PRIMARY_URL='$(FO_PRIMARY_URL)' CURNTVALV_TEST_PG_STANDBY_URL='$(FO_STANDBY_URL)' \
			go test -race -count=1 -run "^TestFailover$$s$$" -v ./internal/source/pg/ || { $(MAKE) --no-print-directory failover-down; exit 1; }; \
	done; $(MAKE) --no-print-directory failover-down

# Upgrades from each release in UPGRADE_FROM to this build (design D34):
# a rolling upgrade, one node at a time with Postgres changes flowing
# (TestRollingUpgrade, design D29), and a stopped one, every node started
# on this build from the old data directories (TestStoppedUpgrade). The
# releases in STOPPED_UPGRADE_FROM are older than the snapshot format this
# build sends, so only the stopped upgrade is supported from them. Each old
# binary is built from its tag once and kept in .cache/.
UPGRADE_FROM ?= v0.4.0 v0.5.0 v0.6.0 v0.7.0 v0.8.0 v0.9.0 v0.10.0 v1.0.0 v1.1.0 v1.2.0
STOPPED_UPGRADE_FROM ?= v0.2.1 v0.3.0

test-upgrade: pg-up
	@for v in $(UPGRADE_FROM) $(STOPPED_UPGRADE_FROM); do \
		dir=$(CURDIR)/.cache/upgrade-$$v; \
		test -x $$dir/curntvalv || { \
			rm -rf $$dir/src && git worktree prune && \
			git worktree add --detach $$dir/src $$v && \
			(cd $$dir/src && go build -o $$dir/curntvalv ./cmd/curntvalv); \
			status=$$?; git worktree remove --force $$dir/src; test $$status = 0 || exit $$status; }; \
		case " $(STOPPED_UPGRADE_FROM) " in \
			*" $$v "*) run='TestStoppedUpgrade$$' ;; \
			*) run='Test(Rolling|Stopped)Upgrade$$' ;; \
		esac; \
		echo "== upgrade from $$v ($$run)"; \
		CURNTVALV_TEST_PG_URL='$(PG_TEST_URL)' CURNTVALV_UPGRADE_FROM_BIN=$$dir/curntvalv \
			go test -count=1 -timeout 20m -run "$$run" -v ./cmd/curntvalv/ || exit 1; \
	done
