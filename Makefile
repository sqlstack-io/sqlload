SHELL := /bin/bash
FENSU := uvx --from 'fensu-cli==0.28.3' --with 'fensu==0.28.3' fensu
# The newer ClickHouse server the ClickHouse tests also run against, beside the default one (25.8).
CLICKHOUSE_LATEST := 26.10
# The older ClickHouse server they also run against: before 25.5, where partitions are rebuilt from their kept rows.
CLICKHOUSE_OLDER := 25.3

.PHONY: check check-ci clean-partial-duckdb-sources test test-unit test-containers test-clickhouse-latest test-clickhouse-older test-python verify bench-perf bench-wheel bench-compare bench-snowflake bench-e2e test-bench-harness

# Lints the default build (DuckDB included) and the build without DuckDB, so both keep compiling.
check:
	cargo fmt --all
	@# Nothing links librdkafka without the kafka feature: a host of the library (sqlload-python-host) gets none.
	@! cargo tree -p sqlload --no-default-features -e normal,build --prefix none 2>/dev/null | grep -q '^rdkafka ' || (echo "rdkafka reaches sqlload without the kafka feature" && false)
	@! cargo tree -p sqlload-python-host -e normal,build --prefix none 2>/dev/null | grep -q '^rdkafka ' || (echo "rdkafka reaches sqlload-python-host" && false)
	@# AWS profiles reach AWS over rustls with ring: nothing builds aws-lc, which needs a C toolchain.
	@! cargo tree -p sqlload -e normal,build --prefix none 2>/dev/null | grep -q '^aws-lc' || (echo "aws-lc reaches sqlload" && false)
	cargo clippy --workspace --all-targets --features sqlload/container-tests,sqlload/odbc --quiet -- -D warnings
	cargo clippy -p sqlload --all-targets --no-default-features --features cli,container-tests --quiet -- -D warnings
	cargo clippy -p sqlload --lib --no-default-features --features cli --quiet -- -D warnings
	$(FENSU) check

check-ci:
	cargo fmt --all --check
	@# Nothing links librdkafka without the kafka feature: a host of the library (sqlload-python-host) gets none.
	@! cargo tree -p sqlload --no-default-features -e normal,build --prefix none 2>/dev/null | grep -q '^rdkafka ' || (echo "rdkafka reaches sqlload without the kafka feature" && false)
	@! cargo tree -p sqlload-python-host -e normal,build --prefix none 2>/dev/null | grep -q '^rdkafka ' || (echo "rdkafka reaches sqlload-python-host" && false)
	@# AWS profiles reach AWS over rustls with ring: nothing builds aws-lc, which needs a C toolchain.
	@! cargo tree -p sqlload -e normal,build --prefix none 2>/dev/null | grep -q '^aws-lc' || (echo "aws-lc reaches sqlload" && false)
	cargo clippy --workspace --all-targets --features sqlload/container-tests,sqlload/odbc --quiet -- -D warnings
	cargo clippy -p sqlload --all-targets --no-default-features --features cli,container-tests --quiet -- -D warnings
	cargo clippy -p sqlload --lib --no-default-features --features cli --quiet -- -D warnings
	$(FENSU) check

test-unit:
	cargo test --workspace --lib --features sqlload/odbc --quiet
	cargo test -p sqlload --test playground --quiet

# CI's rust-cache can restore DuckDB's unpacked bundled sources without their `.complete` marker;
# libduckdb-sys then fails to unpack over them ("Directory not empty") whenever its build script
# reruns, such as after a feature change. Removes only such incomplete trees.
clean-partial-duckdb-sources:
	@for dir in target/duckdb-sources/*/; do \
		[ -d "$$dir" ] && [ ! -e "$$dir.complete" ] && echo "removing incomplete $$dir" && rm -rf "$$dir"; \
	done; true

# Needs Docker: Redpanda, Postgres, SeaweedFS (S3) and ClickHouse containers, a local fake Snowflake, and DuckDB;
# and unixODBC with the PostgreSQL ODBC driver (Debian and Ubuntu: unixodbc-dev odbc-postgresql) for the ODBC source.
# The AWS variables are the test containers' credentials.
test-containers:
	AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test cargo test -p sqlload --features container-tests,odbc --test exporter --quiet -- --test-threads=2
	AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test cargo test -p sqlload --features container-tests,odbc --test loader --quiet -- --test-threads=2
	cargo test -p sqlload --features container-tests,odbc --test playground --quiet -- postgres
	cargo test -p sqlload --features container-tests,odbc --test query --quiet

# The ClickHouse container tests again, on the newer server.
test-clickhouse-latest:
	SQLLOAD_TEST_CLICKHOUSE_TAG=$(CLICKHOUSE_LATEST) AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test cargo test -p sqlload --features container-tests,odbc --test loader --quiet -- to_clickhouse --test-threads=2

# The ClickHouse container tests again, on the older server.
test-clickhouse-older:
	SQLLOAD_TEST_CLICKHOUSE_TAG=$(CLICKHOUSE_OLDER) AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test cargo test -p sqlload --features container-tests,odbc --test loader --quiet -- to_clickhouse --test-threads=2

# Installs sqlload-api (pure Python, which sqlload pins) and builds the sqlload extension (debug) into .venv, and runs
# both packages' tests.
test-python:
	uv venv --quiet --allow-existing --python 3.12 .venv
	uv pip install --quiet --python .venv/bin/python 'maturin>=1.9,<2' pytest pytest-xdist pyarrow polars pandas orjson duckdb
	uv pip install --quiet --python .venv/bin/python -e packages/sqlload-api
	cd packages/sqlload && VIRTUAL_ENV=$(CURDIR)/.venv $(CURDIR)/.venv/bin/maturin develop --uv --quiet --features odbc
	# A host of its own on sqlload-python-host, which loads through the same engine (never published).
	cd tests/external_host && VIRTUAL_ENV=$(CURDIR)/.venv $(CURDIR)/.venv/bin/maturin develop --uv --quiet
	# The repository root as rootdir: otherwise pytest roots at the first argument's pyproject.toml (sqlload-api's), and names the other tests from there.
	.venv/bin/python -m pytest --rootdir $(CURDIR) packages/sqlload-api/tests packages/sqlload/tests tests/external_host -n auto --dist loadfile

test: test-unit test-containers

verify: check-ci test

# Instruction counts of the hot paths under Callgrind; needs valgrind and gungraun-runner 0.20.
# Extra arguments go to gungraun, for example BENCH_ARGS='--save-summary=json'.
bench-perf:
	cargo bench -p sqlload-benches --bench hot_paths --quiet -- $(BENCH_ARGS)

# The sqlload wheel, built from this tree with the release profile (the published wheels' dist profile only sets
# codegen-units = 1, which builds slower), in the harness's environment, with the sqlload-api it
# pins installed from this tree too (it reaches PyPI only with the release).
bench-wheel:
	cd benchmarks && uv sync --quiet --locked $(BENCH_GROUPS)
	rm -rf benchmarks/.wheels
	cd packages/sqlload && VIRTUAL_ENV=$(CURDIR)/benchmarks/.venv $(CURDIR)/benchmarks/.venv/bin/maturin build --release --quiet --out $(CURDIR)/benchmarks/.wheels
	uv pip install --quiet --python benchmarks/.venv/bin/python --reinstall --no-deps ./packages/sqlload-api benchmarks/.wheels/*.whl

# Compares sqlload with dlt and ingestr (needs Docker); on demand, not in CI. Results go to
# BENCH_OUT; BENCH_ARGS takes the harness's options (see benchmarks/README.md).
BENCH_OUT ?= benchmarks/results
bench-compare: bench-wheel
	cd benchmarks/envs/dlt && uv sync --quiet --locked
	cd benchmarks/envs/ingestr && uv sync --quiet --locked
	cd benchmarks && .venv/bin/python -m sqlload_bench --out $(abspath $(BENCH_OUT)) $(BENCH_ARGS)

# The Snowflake scenarios, on a schema of your own; every variable they need is in benchmarks/README.md.
bench-snowflake:
	$(MAKE) bench-compare BENCH_GROUPS='--group snowflake' BENCH_ARGS='--scenarios snowflake $(BENCH_ARGS)'

# The non-gating end-to-end timing CI reports: sqlload alone, Postgres to DuckDB, 1M narrow rows.
bench-e2e: bench-wheel
	cd benchmarks && .venv/bin/python -m sqlload_bench --out $(abspath $(BENCH_OUT)) --size e2e --scenarios pg_narrow --competitors sqlload --runs 1 --warmup 0

test-bench-harness:
	cd benchmarks && uv sync --quiet --locked --group dev && .venv/bin/python -m pytest tests/test_harness.py -q -p no:cacheprovider
