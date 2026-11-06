"""Test MINIMAL CDC against a disposable MySQL instance. See README.md."""

import json
import os
from pathlib import Path
import shlex
import socket
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.error import URLError
from urllib.request import urlopen
import uuid


class Webhook(BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.calls.append((self.path, self.headers.get("Idempotency-Key"), body))
        # The first update succeeds on retry; row 3 exhausts retries.
        first_update = body["event"] == "update" and self.server.reject_update
        if first_update:
            self.server.reject_update = False
        self.send_response(503 if first_update or body["primary_id"] == 3 else 204)
        self.end_headers()

    def log_message(self, *args):
        pass


@contextmanager
def running_consumer(command, port):
    process = subprocess.Popen(command)
    try:
        for _ in range(120):
            if process.poll() is not None:
                raise RuntimeError(f"Consumer exited before ready: {process.returncode}")
            try:
                with urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as response:
                    if json.load(response)["status"] == "UP":
                        break
            except (URLError, TimeoutError):
                pass
            time.sleep(0.25)
        else:
            raise RuntimeError("Consumer readiness timed out")
        yield
    finally:
        process.terminate()
        try:
            code = process.wait(timeout=50)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise
        if code:
            raise RuntimeError(f"Consumer exited with status {code}")


def await_calls(server, count):
    deadline = time.monotonic() + 30
    while len(server.calls) < count:
        if time.monotonic() > deadline:
            raise RuntimeError(f"Expected {count} webhooks, got {server.calls}")
        time.sleep(0.1)


def main():
    if not os.environ.get("MYSQL_URL"):
        raise SystemExit("Set MYSQL_URL to the disposable MySQL instance")
    mysql = shlex.split(os.environ.get("SMOKE_MYSQL", "mysql --protocol=tcp -h127.0.0.1 -uroot"))

    def sql(statement, *, check=True):
        result = subprocess.run(mysql, input=statement, text=True, capture_output=True, timeout=15)
        if check and result.returncode:
            raise RuntimeError(f"SQL failed: {result.stderr}")
        return result

    for _ in range(90):
        ready = sql("SELECT 1", check=False)
        if ready.returncode == 0:
            break
        time.sleep(1)
    else:
        raise RuntimeError(f"MySQL readiness timed out: {ready.stderr}")

    schema = f"pikachu_smoke_{uuid.uuid4().hex[:12]}"
    sql(f"CREATE DATABASE {schema}")
    try:
        sql(f"""USE {schema};
            CREATE TABLE users (id BIGINT PRIMARY KEY, note VARCHAR(32), stable INT NOT NULL)
                ENGINE=InnoDB;
            INSERT INTO users VALUES (99, 'before startup', 99);""")
        with tempfile.TemporaryDirectory() as tmp, HTTPServer(("127.0.0.1", 0), Webhook) as server:
            server.calls = []
            server.reject_update = True
            threading.Thread(target=server.serve_forever, daemon=True).start()
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                health_port = sock.getsockname()[1]
            config = Path(tmp) / "config.yaml"
            tasks = Path(tmp) / "tasks.yaml"
            config.write_text(f"""database:
  url_env: MYSQL_URL
  database: {schema}
  server_id: 901001
  read_timeout: 60s
dispatcher:
  worker_count: 1
  queue_size: 4
  max_retries: 1
  retry_base_delay: 1s
  retry_max_delay: 3s
  timeout: 3s
callback_host: http://127.0.0.1:{server.server_port}
server:
  enabled: true
  bind: 127.0.0.1
  port: {health_port}
  path: /health
""")
            tasks.write_text("""tasks:
  - task_id: smoke
    name: smoke
    table_name: users
    events: [insert, update, delete]
    callback_url: /users
""")
            image = os.environ.get("SMOKE_IMAGE")
            if image:
                command = [
                    "docker", "run", "--rm", "--network", "host", "--env", "MYSQL_URL",
                    "--volume", f"{config}:/app/config.yaml:ro",
                    "--volume", f"{tasks}:/app/tasks.yaml:ro", image,
                ]
            else:
                binary = os.environ.get("SMOKE_BINARY", "target/debug/pikachu-rs")
                command = [binary, "--config", str(config), "--tasks", str(tasks)]

            try:
                with running_consumer(command, health_port):
                    sql(f"""USE {schema};
                        INSERT INTO users VALUES (1, 'before', 7);
                        START TRANSACTION;
                        INSERT INTO users VALUES (2, 'rolled back', 8);
                        ROLLBACK;
                        UPDATE users SET note = NULL WHERE id = 1;
                        INSERT INTO users VALUES (3, 'webhook fails', 3);
                        DELETE FROM users WHERE id = 1;""")
                    await_calls(server, 6)
                sql(f"INSERT INTO {schema}.users VALUES (4, 'offline import', 4)")
                with running_consumer(command, health_port):
                    sql(f"INSERT INTO {schema}.users VALUES (5, 'after restart', 5)")
                    await_calls(server, 7)
            finally:
                server.shutdown()

            calls = server.calls
            observed = [(body["event"], body["primary_id"]) for _, _, body in calls]
            assert observed == [
                ("insert", 1), ("update", 1), ("update", 1), ("insert", 3),
                ("insert", 3), ("delete", 1), ("insert", 5),
            ], calls
            assert all(path == "/users" and key for path, key, _ in calls), calls
            assert calls[0][2]["data"] == {"id": 1, "note": "before", "stable": 7}, calls
            update = calls[1][2]
            assert update["old_data"] == {"id": 1}, update
            assert update["new_data"] == {"note": None}, update
            assert calls[5][2]["data"] == {"id": 1}, calls
            assert calls[1][1] == calls[2][1] and calls[3][1] == calls[4][1], calls
            assert len({key for _, key, _ in calls}) == 5, calls
    finally:
        sql(f"DROP DATABASE {schema}")
    print("MINIMAL images, rollback, retries and skipping offline changes verified")


if __name__ == "__main__":
    main()
