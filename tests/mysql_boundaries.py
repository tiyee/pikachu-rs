"""Live CDC restart, DDL, schema and transaction-limit probes for a disposable MySQL."""

import time


def _check(condition, message):
    if not condition:
        raise AssertionError(message)


def _wait_insert(env, table, pk):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        for path, _, body in env.calls():
            if (body.get("table"), body.get("event"), body.get("primary_id")) == (table, "insert", pk):
                return path, body
        if env.alive() is False:
            raise AssertionError(f"CDC exited before delivering {table} id={pk}")
        time.sleep(0.1)
    raise AssertionError(f"timed out waiting for {table} id={pk}")


def _must_fail(env, *messages):
    log = env.wait_failed()
    for expected in messages:
        _check(expected.lower() in log.lower(), f"expected {expected!r}; observed {log[-500:]!r}")


def _restart_skip_import(env):
    before, offline, after = 900001, list(range(900010, 900026)), 900100
    start = len(env.calls())
    env.sql(f"INSERT INTO cdc_matrix.barriers VALUES ({before})")
    _wait_insert(env, "barriers", before)
    env.pause()
    values = ",".join(f"({pk})" for pk in offline)
    env.sql(f"START TRANSACTION; INSERT INTO cdc_matrix.barriers VALUES {values}; COMMIT")
    count = env.sql("SELECT COUNT(*) FROM cdc_matrix.barriers WHERE id BETWEEN 900010 AND 900025")
    _check(int(count.strip()) == len(offline), f"offline import did not commit: {count!r}")
    env.resume()
    env.sql(f"INSERT INTO cdc_matrix.barriers VALUES ({after})")
    _wait_insert(env, "barriers", after)
    env.stop(expect_clean=True)  # Check the completed queue as well as the first live marker.
    sequence = [(path, body.get("primary_id")) for path, _, body in env.calls()[start:]]
    _check(sequence == [("/barriers", before), ("/barriers", after)], f"unexpected callbacks: {sequence!r}")


def _ddl(env, operation):
    table = f"boundary_{operation.lower()}"
    # CREATE is exercised in a different schema while the application watches its normal tables.
    if operation == "CREATE":
        env.start()
        statement = f"CREATE TABLE cdc_matrix_other.{table}(id INT PRIMARY KEY) ENGINE=InnoDB"
    else:
        env.sql(f"CREATE TABLE cdc_matrix.{table}(id INT PRIMARY KEY) ENGINE=InnoDB")
        env.start(table=table)
        target = f"cdc_matrix.{table}"
        statement = {
            "ALTER": f"ALTER TABLE {target} ADD COLUMN note INT",
            "TRUNCATE": f"TRUNCATE TABLE {target}",
            "RENAME": f"RENAME TABLE {target} TO {target}_renamed",
            "DROP": f"DROP TABLE {target}",
        }[operation]
    start = len(env.calls())
    env.sql(statement)
    _must_fail(env, "DDL/statement encountered", operation, table)
    _check(len(env.calls()) == start, "DDL unexpectedly produced a row callback")
    if operation == "ALTER":
        env.stop()
        env.start(table=table)
        env.sql(f"INSERT INTO cdc_matrix.{table} VALUES (1, 42)")
        _, payload = _wait_insert(env, table, 1)
        _check(payload.get("data") == {"id": 1, "note": 42}, f"stale schema after restart: {payload!r}")


def _wrong_row_image(env):
    env.sql("SET GLOBAL binlog_row_image='FULL'")
    try:
        env.spawn()
        _must_fail(env, "requires binlog_row_image=MINIMAL")
    finally:
        env.sql("SET GLOBAL binlog_row_image='MINIMAL'")


def _invalid_key(env, table, definitions, expected):
    # 8.0.30+ can synthesize a primary key at CREATE time. Disable this in
    # the fixture session so the test is independent of the server default.
    options = ""
    if env.sql("SHOW VARIABLES LIKE 'sql_generate_invisible_primary_key'").strip():
        options = "SET SESSION sql_generate_invisible_primary_key=OFF;"
    env.sql(f"{options} CREATE TABLE cdc_matrix.{table}({definitions}) ENGINE=InnoDB")
    env.spawn(table=table)
    _must_fail(env, f"cdc_matrix.{table} {expected}")


def _transaction_limit(env):
    table = "boundary_budget"
    target = f"cdc_matrix.{table}"
    env.sql(f"CREATE TABLE {target}(id INT PRIMARY KEY, body BLOB NOT NULL) ENGINE=InnoDB")
    env.start(table=table, extra_database={"max_transaction_bytes": 2048})
    env.sql(f"INSERT INTO {target} VALUES (1,'ok')")
    _wait_insert(env, table, 1)
    start = len(env.calls())
    env.sql(f"""START TRANSACTION;
        INSERT INTO {target} VALUES (2,'small first row');
        INSERT INTO {target} VALUES (3,REPEAT('x',8192));
        COMMIT""")
    _must_fail(env, "transaction exceeds configured 2048-byte memory budget")
    _check(len(env.calls()) == start, "oversized transaction was partially delivered")


def run_boundaries(env):
    """Run each probe independently and leave no consumer process running."""
    results = []

    def probe(name, run, *args):
        result = {"case": name, "status": "pass"}
        try:
            run(env, *args)
        except Exception as error:
            result.update(status="fail", detail=str(error))
        finally:
            env.stop()
        results.append(result)

    probe("restart_skips_committed_offline_import", _restart_skip_import)
    for operation in ["ALTER", "RENAME", "TRUNCATE", "DROP", "CREATE"]:
        name = "ddl_create_other_schema" if operation == "CREATE" else f"ddl_{operation.lower()}"
        probe(name, _ddl, operation)
    probe("reject_full_row_image", _wrong_row_image)
    probe("reject_missing_primary_key", _invalid_key, "boundary_no_key", "id INT UNIQUE",
          "requires a primary key")
    probe("reject_composite_primary_key", _invalid_key, "boundary_compound", "a INT,b INT, PRIMARY KEY(a,b)",
          "requires exactly one primary-key column; found 2")
    probe("reject_oversized_transaction_atomically", _transaction_limit)
    return results
