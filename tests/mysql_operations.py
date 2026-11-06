"""Shared SQL and webhook assertions for an isolated MySQL compatibility run.

Create SETUP_SQL before starting CDC. Use database cdc_matrix, TASKS_YAML,
one delivery worker, and a fresh webhook receiver that acknowledges every POST.
The SQL callback executes each string in a single session and raises on errors.
"""

from datetime import datetime
import json
from pathlib import PurePosixPath
import re
import secrets
import time


SETUP_SQL = """
CREATE DATABASE cdc_matrix CHARACTER SET utf8mb4;
CREATE DATABASE cdc_matrix_other CHARACTER SET utf8mb4;
USE cdc_matrix;
CREATE TABLE items (id BIGINT PRIMARY KEY, note VARCHAR(64), qty INT NOT NULL) ENGINE=InnoDB;
CREATE TABLE barriers (id INT PRIMARY KEY) ENGINE=InnoDB;
CREATE TABLE ignored (id INT PRIMARY KEY) ENGINE=InnoDB;
CREATE TABLE filtered (id INT PRIMARY KEY, qty INT NOT NULL) ENGINE=InnoDB;
CREATE TABLE trigger_input (id BIGINT PRIMARY KEY) ENGINE=InnoDB;
CREATE TRIGGER create_item AFTER INSERT ON trigger_input FOR EACH ROW
    INSERT INTO items VALUES (NEW.id, 'trigger', 9);
CREATE TABLE cdc_matrix_other.items LIKE cdc_matrix.items;
CREATE TABLE typed_values (
    id VARCHAR(32) PRIMARY KEY,
    signed_v BIGINT NOT NULL, unsigned_v BIGINT UNSIGNED NOT NULL,
    dec_v DECIMAL(20,6) NOT NULL, ratio DOUBLE NOT NULL,
    utf_text TEXT NOT NULL, raw_v VARBINARY(8) NOT NULL, blob_v BLOB NOT NULL,
    mask_v BIT(9) NOT NULL, enum_v ENUM('red','blue') NOT NULL,
    set_v SET('a','b','c') NOT NULL, year_v YEAR NOT NULL,
    date_v DATE NOT NULL, time_v TIME NOT NULL,
    datetime_v DATETIME NOT NULL, timestamp_v TIMESTAMP NOT NULL,
    json_v JSON NOT NULL
) ENGINE=InnoDB;
CREATE TABLE decimal_keys (id DECIMAL(20,6) PRIMARY KEY) ENGINE=InnoDB;
INSERT INTO items VALUES (99, 'before startup', 9);
"""

TASKS_YAML = """tasks:
  - {task_id: items, table_name: items, events: [insert, update, delete], callback_url: /items}
  - {task_id: barriers, table_name: barriers, events: [insert], callback_url: /barriers}
  - {task_id: first, table_name: filtered, events: [insert], callback_url: /filtered}
  - {task_id: second, table_name: filtered, events: [insert], callback_url: /audit}
  - {task_id: typed, table_name: typed_values, events: [insert], callback_url: /types}
  - {task_id: decimal, table_name: decimal_keys, events: [insert], callback_url: /decimal}
"""


def event(op, table, pk, **images):
    return dict(event=op, table=table, primary_id=pk, **images)


def inserted(pk, note, qty):
    return ("/items", event("insert", "items", pk, data=dict(id=pk, note=note, qty=qty)))


def updated(old_id, **fields):
    return ("/items", event("update", "items", fields.get("id", old_id),
                            old_data={"id": old_id}, new_data=fields))


def deleted(pk):
    return ("/items", event("delete", "items", pk, data={"id": pk}))


def _cases():
    """Each candidate is a complete allowed sequence of (HTTP path, JSON) pairs."""
    yield "startup_no_history", "SELECT 1", [[]]
    yield "single_insert", "INSERT INTO items VALUES(100,'first',1)", [[inserted(100, "first", 1)]]
    yield "multi_insert", "INSERT INTO items VALUES(101,'a',2),(102,'b',3)", [
        [inserted(101, "a", 2), inserted(102, "b", 3)]]
    yield "sparse_update", "UPDATE items SET qty=4 WHERE id=100", [[updated(100, qty=4)]]
    yield "explicit_null", "UPDATE items SET note=NULL WHERE id=100", [[updated(100, note=None)]]
    yield "primary_key_update", "UPDATE items SET id=103 WHERE id=100", [[updated(100, id=103)]]
    yield "multi_update", "UPDATE items SET qty=qty+10 WHERE id IN(101,102) ORDER BY id", [
        [updated(101, qty=12), updated(102, qty=13)]]
    yield "multi_delete", "DELETE FROM items WHERE id IN(101,102) ORDER BY id", [
        [deleted(101), deleted(102)]]
    yield "zero_rows_and_duplicate_ignore", """
        UPDATE items SET qty=0 WHERE id=777;
        DELETE FROM items WHERE id=777;
        INSERT IGNORE INTO items VALUES (103,'ignored',0);
        UPDATE items SET qty=qty WHERE id=103;
    """, [[]]
    yield "commit", """
        START TRANSACTION;
        INSERT INTO items VALUES(110,'txn',1);
        UPDATE items SET qty=7 WHERE id=110;
        DELETE FROM items WHERE id=110;
        COMMIT;
    """, [[inserted(110, "txn", 1), updated(110, qty=7), deleted(110)]]
    yield "rollback", """
        START TRANSACTION;
        INSERT INTO items VALUES(111,'rollback',4);
        DELETE FROM items WHERE id=103;
        ROLLBACK;
    """, [[]]
    yield "foreign_schema_and_table", """
        INSERT INTO cdc_matrix_other.items VALUES(200,'other db',1);
        INSERT INTO ignored VALUES(1);
    """, [[]]
    filtered = event("insert", "filtered", 1, data=dict(id=1, qty=3))
    yield "filter_and_fanout", """
        INSERT INTO filtered VALUES(1,3);
        UPDATE filtered SET qty=4 WHERE id=1;
        DELETE FROM filtered WHERE id=1;
    """, [[("/filtered", filtered), ("/audit", filtered)]]
    yield "insert_select", "INSERT INTO items SELECT 120, 'copied', qty FROM items WHERE id=103", [
        [inserted(120, "copied", 4)]]
    yield "upsert_insert", """
        INSERT INTO items VALUES (125,'created',9) ON DUPLICATE KEY UPDATE qty=11
    """, [[inserted(125, "created", 9)]]
    # For upserts, some server implementations mark additional INSERT columns
    # writable in the after-image. Every supplied field must reflect the final row.
    yield "upsert_update", """
        INSERT INTO items VALUES (125,'unused',9) ON DUPLICATE KEY UPDATE qty=11
    """, [[updated(125, **after)] for after in [
        dict(qty=11), dict(id=125, qty=11), dict(note="created", qty=11),
        dict(id=125, note="created", qty=11)]]
    # InnoDB may optimize REPLACE into an UPDATE of the existing row.
    yield "replace_existing", "REPLACE INTO items VALUES(125,'replaced',15)", [
        [deleted(125), inserted(125, "replaced", 15)],
        [updated(125, note="replaced", qty=15)],
        [updated(125, id=125, note="replaced", qty=15)]]
    yield "trigger_side_effect", "INSERT INTO trigger_input VALUES(130)", [
        [inserted(130, "trigger", 9)]]

    note = "x" * 60
    ids = range(2000, 2160)
    tuples = ",".join(f"({pk},'{note}',{pk})" for pk in ids)
    yield "bulk_160_rows", f"INSERT INTO items VALUES {tuples}", [
        [inserted(pk, note, pk) for pk in ids]]
    yield "load_data_infile", None, [[inserted(171, "from file", 1), inserted(172, "second", 2)]]
    yield "binlog_rotation", """
        FLUSH BINARY LOGS;
        INSERT INTO items VALUES(140,'rotated',5);
    """, [[inserted(140, "rotated", 5)]]
    yield "decimal_primary_key", "INSERT INTO decimal_keys VALUES(-12345678901234.000001)", [[
        ("/decimal", event("insert", "decimal_keys", "-12345678901234.000001",
                           data={"id": "-12345678901234.000001"}))]]
    # The webhook preserves the raw binlog bytes for date/time and binary JSON.
    date = 2024 * 512 + 2 * 32 + 29
    packed_datetime = (((2024 * 13 + 2) << 5 | 29) << 17) | (1 << 12 | 2 << 6 | 3)
    values = dict(id="键🦊", signed_v=-9223372036854775808, unsigned_v=18446744073709551615,
                  dec_v="-12345678901234.000001", ratio=1.25, utf_text="测试🌍",
                  raw_v=[0, 255, 128], blob_v=[222, 173, 0], mask_v=257,
                  enum_v=2, set_v=5, year_v=2024, date_v=list(date.to_bytes(3, "little")),
                  time_v=[128, 16, 131],
                  datetime_v=list((packed_datetime + (1 << 39)).to_bytes(5, "big")),
                  timestamp_v=[0, 0, 0, 1], json_v=[4, 0])
    yield "typed_columns_and_text_key", """
        SET time_zone='+00:00';
        INSERT INTO typed_values VALUES(
          '键🦊',-9223372036854775808,18446744073709551615,-12345678901234.000001,1.25,
          '测试🌍',X'00FF80',X'DEAD00',b'100000001','blue','a,c',2024,
          '2024-02-29','01:02:03','2024-02-29 01:02:03','1970-01-01 00:00:01',CAST('null' AS JSON));
    """, [[("/types", event("insert", "typed_values", values["id"], data=values))]]
    yield "savepoint_nested_release", """
        START TRANSACTION;
        INSERT INTO items VALUES(153,'first',3);
        SAVEPOINT `outer point`;
        INSERT INTO items VALUES(154,'outer',3);
        SAVEPOINT inner_point;
        INSERT INTO items VALUES(155,'inner',3);
        SAVEPOINT inner_point;
        INSERT INTO items VALUES(156,'discard',3);
        ROLLBACK TO SAVEPOINT inner_point;
        RELEASE SAVEPOINT inner_point;
        RELEASE SAVEPOINT `outer point`;
        INSERT INTO items VALUES(157,'after release',3);
        COMMIT;
    """, [[inserted(153, "first", 3), inserted(154, "outer", 3),
           inserted(155, "inner", 3), inserted(157, "after release", 3)]]
    yield "savepoint", """
        START TRANSACTION;
        INSERT INTO items VALUES(151,'keep',3);
        SAVEPOINT s1;
        INSERT INTO items VALUES(152,'discard',3);
        ROLLBACK TO SAVEPOINT s1;
        COMMIT;
    """, [[inserted(151, "keep", 3)]]


def _checked(call, keys):
    path, key, raw = call
    if not isinstance(key, str) or not re.fullmatch(r"[a-f0-9]{64}", key) or key in keys:
        raise ValueError(f"unexpected or reused Idempotency-Key: {key!r}")
    keys.add(key)
    body = dict(raw)
    stamp = body.pop("timestamp", "")
    iso = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.\d{1,9})?(Z|[+-]\d\d:\d\d)",
                       stamp) if isinstance(stamp, str) else None
    if not iso:
        raise ValueError(f"invalid RFC3339 timestamp: {stamp!r}")
    # Older Python editions accept only microseconds; the application can emit nanoseconds.
    datetime.fromisoformat(iso[1] + iso[2].replace("Z", "+00:00"))
    return path, body


def _difference(actual, expected):
    if actual in expected:
        return ""
    first = expected[0]
    pos = next((n for n, (a, b) in enumerate(zip(actual, first)) if a != b),
               min(len(actual), len(first)))
    def at(seq):
        return json.dumps(seq[pos] if pos < len(seq) else "<end>", ensure_ascii=False)
    return (f"callback {pos+1}: observed {at(actual)}, expected {at(first)}; "
            f"received {len(actual)}, expected {len(first)} (first allowed encoding)")


def _load_file_statement(sql):
    # The DB lives in a disposable container. Let MySQL's own FILE policy pick
    # the directory; all files disappear with the container and its data volume.
    encoded = sql("SELECT IFNULL(HEX(@@GLOBAL.secure_file_priv),'DISABLED')")
    if encoded == "DISABLED":
        return None
    directory = PurePosixPath(bytes.fromhex(encoded).decode("utf-8") or "/tmp")
    if not directory.is_absolute():
        raise ValueError(f"expected absolute secure_file_priv: {directory}")
    path = str(directory / f"pikachu-matrix-{secrets.token_hex(8)}.tsv")
    quoted = "'" + path.replace("\\", "\\\\").replace("'", "''") + "'"
    sql(f"""SELECT id,note,qty INTO OUTFILE {quoted}
        FROM (SELECT 171 AS id,'from file' AS note,1 AS qty UNION ALL SELECT 172,'second',2) s
        ORDER BY id""")
    return f"LOAD DATA INFILE {quoted} INTO TABLE items CHARACTER SET utf8mb4 (id,note,qty)"


def run_operations(sql, calls, check_alive=lambda: None, timeout=30):
    """Return per-case pass/fail/skip results; no Docker dependency.

    A committed marker after every case (including negative assertions) separates
    callback windows. One worker preserves binlog/route order. check_alive may
    raise with a diagnostic or return False if the consumer has exited.
    """
    cases = list(_cases())
    prefix = "SET NAMES utf8mb4; USE cdc_matrix;"
    errors = {}
    skips = {}
    for n, (name, stmt, _) in enumerate(cases, 1):
        marker_sql = f"INSERT INTO barriers VALUES ({n});"
        try:
            if name == "load_data_infile":
                stmt = _load_file_statement(sql)
                if stmt is None:
                    skips[n] = "server disables file operations (secure_file_priv=NULL)"
                    stmt = "SELECT 1"
            sql(prefix + stmt.rstrip().rstrip(";") + ";" + marker_sql)
        except Exception as err:
            errors[n] = f"SQL failed: {err}"
            # A statement failure can prevent the CLI from executing the marker.
            try:
                sql(prefix + marker_sql)
            except Exception as second:
                errors[n] += f"; marker SQL failed: {second}"
                break

    deadline = time.monotonic() + timeout
    stopped = ""
    records = []
    while True:
        records = calls()
        if any(path == "/barriers" and body["primary_id"] == len(cases) for path, _, body in records):
            break
        try:
            if check_alive() is False:
                raise RuntimeError("consumer exited")
        except Exception as err:
            stopped = str(err)
            records = calls()
            break
        if time.monotonic() >= deadline:
            stopped = f"deadline waiting for barrier ({timeout}s)"
            break
        time.sleep(0.1)

    keys = set()
    cursor = 0
    results = []
    lost_boundary = False
    for n, (name, _, expected) in enumerate(cases, 1):
        result = {"case": name, "status": "pass"}
        if lost_boundary:
            result.update(status="skip", detail="preceding case did not reach its binlog marker")
        else:
            end = next((i for i in range(cursor, len(records)) if records[i][0] == "/barriers"), None)
            if end is None:
                lost_boundary = True
                result.update(status="fail", detail=errors.get(n) or stopped or f"missing barrier {n}")
                if cursor < len(records):
                    result["detail"] += f"; callbacks before missing marker: {records[cursor:cursor+2]!r}"
            else:
                try:
                    actual = [_checked(row, keys) for row in records[cursor:end]]
                    barrier = _checked(records[end], keys)
                    if barrier != ("/barriers", event("insert", "barriers", n, data={"id": n})):
                        lost_boundary = True
                        raise ValueError(f"expected barrier {n}, observed {barrier!r}")
                    detail = errors.get(n) or _difference(actual, [[]] if n in skips else expected)
                    if detail:
                        result.update(status="fail", detail=detail)
                    elif n in skips:
                        result.update(status="skip", detail=skips[n])
                except (ValueError, TypeError, KeyError) as err:
                    result.update(status="fail", detail=str(err))
                cursor = end + 1
        results.append(result)
    if cursor < len(records) and not lost_boundary:
        results[-1].update(status="fail", detail=f"unexpected callbacks past final marker: {records[cursor:cursor+2]!r}")
    return results


def test_savepoint_exit_classification():
    """Exercise the real report boundary without MySQL, Docker or a webhook."""
    cases = list(_cases())
    assert cases[-1][0] == "savepoint"
    prior = []

    def append(records, path, body):
        records.append((path, f"{len(records)+1:064x}", dict(body, timestamp="2026-01-01T00:00:00Z")))

    for n, (_, _, alternatives) in enumerate(cases[:-1], 1):
        for path, body in alternatives[0]:
            append(prior, path, body)
        append(prior, "/barriers", event("insert", "barriers", n, data={"id": n}))

    signature = "DDL/statement encountered; stop and migrate the schema snapshot: SAVEPOINT `s1`"

    def run(records, diagnostic):
        def alive():
            if diagnostic:
                raise RuntimeError(diagnostic)
        return run_operations(lambda sql: "", lambda: records, alive, timeout=0)[-1]

    rejected = run(prior, signature)
    assert rejected["status"] == "fail" and rejected["detail"] == signature
    assert run(prior, "replication connection lost")["status"] == "fail"
    assert run(prior, None)["status"] == "fail"  # Still running, no marker.
    released = list(prior)
    append(released, *inserted(151, "keep", 3))
    assert run(released, signature)["status"] == "fail"
    append(released, "/barriers", event("insert", "barriers", len(cases), data={"id": len(cases)}))
    assert run(released, None)["status"] == "pass"
    leaked = list(prior)
    append(leaked, *inserted(151, "keep", 3))
    append(leaked, *inserted(152, "discard", 3))
    append(leaked, "/barriers", event("insert", "barriers", len(cases), data={"id": len(cases)}))
    assert run(leaked, None)["status"] == "fail"


if __name__ == "__main__":
    test_savepoint_exit_classification()
    print("SAVEPOINT result classification verified")
