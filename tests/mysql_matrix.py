"""Run release-series tests with Docker, private networks and throwaway databases."""
import argparse
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
import uuid

from mysql_boundaries import run_boundaries
from mysql_operations import SETUP_SQL, TASKS_YAML, run_operations

# One pinned server per default mysql-canal 2.2.0 VersionRegistry entry.
VERSIONS = ("5.7.44", "8.0.46", "8.1.0", "8.2.0", "8.3.0", "8.4.13",
            "9.0.1", "9.7.4", "26.10.0")
HERE = Path(__file__).resolve().parent


def docker(*args, stdin=None, check=True, timeout=150):
    try:
        result = subprocess.run(["docker", *args], input=stdin, text=True,
                                capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        # The argument list can include the disposable database password.
        raise RuntimeError(f"docker {args[0]} timed out after {timeout}s") from None
    if check and result.returncode:
        raise RuntimeError((result.stderr or result.stdout or "Docker command failed").strip()[-2500:])
    return result


def wait(probe, seconds, name):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = probe()
        if value:
            return value
        time.sleep(0.2)
    raise RuntimeError(f"timed out waiting for {name}")


class Environment:
    def __init__(self, directory, image):
        self.directory = Path(directory).resolve()
        self.name = "pikachu-matrix-" + uuid.uuid4().hex[:12]
        self.db, self.hook, self.app = [self.name + "-" + s for s in ("db", "hook", "cdc")]
        self.root_pw, self.cdc_pw = secrets.token_hex(16), secrets.token_hex(16)
        self.image = image
        self.containers = []

    def launch(self, name, alias, *args):
        # Register before startup so Docker create/start errors can also be cleaned.
        self.containers.append(name)
        docker("run", "-d", "--name", name, "--network", self.name,
               "--network-alias", alias, *args)

    def drop_container(self, name):
        if name in self.containers:
            result = docker("rm", "-fv", name, check=False)
            if result.returncode and "No such container" not in result.stderr:
                raise RuntimeError(result.stderr.strip())
            self.containers.remove(name)

    def cleanup(self):
        for name in reversed(self.containers.copy()):
            self.drop_container(name)
        docker("network", "rm", self.name)

    def sql(self, statement, check=True):
        result = docker("exec", "-i", "-e", "MYSQL_PWD=" + self.root_pw, self.db, "mysql",
                        "--protocol=tcp", "-h127.0.0.1", "-uroot", "-NB",
                        "--default-character-set=utf8mb4", stdin=statement, check=check)
        return result.stdout.strip() if check else result

    def boot(self, tag, gtid, checksum):
        # Some historical official images disable FILE operations by default.
        # Give mysqld a private, empty import directory on every run.
        ids = docker("run", "--rm", "--network", "none", "--entrypoint", "sh", tag,
                     "-c", "id -u mysql; id -g mysql").stdout.split()
        uid, gid = map(int, ids)
        import_dir = f"/matrix-import:rw,noexec,nosuid,nodev,size=4m,mode=0770,uid={uid},gid={gid}"
        self.launch(self.db, "db", "--memory=620m", "--tmpfs", import_dir, "-e", "MYSQL_ROOT_PASSWORD=" + self.root_pw,
                    tag, "--server-id=11", "--log-bin=binlog", "--binlog-format=ROW",
                    "--binlog-row-image=MINIMAL", "--innodb-buffer-pool-size=64M",
                    "--secure-file-priv=/matrix-import",
                    "--performance-schema=OFF", "--gtid-mode=" + gtid,
                    "--enforce-gtid-consistency=ON", "--binlog-checksum=" + checksum)

        def ready():
            self.require_running(self.db)
            return self.sql("SELECT 1", check=False).returncode == 0
        wait(ready, 120, "MySQL startup")
        row = self.sql("SELECT VERSION(),@@binlog_format,@@binlog_row_image,@@gtid_mode,@@binlog_checksum")
        self.sql(SETUP_SQL)
        self.sql("CREATE USER 'cdc'@'%' IDENTIFIED BY '" + self.cdc_pw + "'; "
                 "GRANT SELECT ON cdc_matrix.* TO 'cdc'@'%'; "
                 "GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD ON *.* TO 'cdc'@'%';")
        self.launch(self.hook, "hook", "-v", f"{HERE / 'mysql_receiver.py'}:/receiver.py:ro",
                    "python:3.13-alpine", "python", "/receiver.py")
        wait(lambda: self.get("http://127.0.0.1:8000/") is not None, 20, "webhook recorder")
        version, fmt, image, actual_gtid, actual_checksum = row.split("\t")
        if (fmt, image, actual_gtid, actual_checksum) != ("ROW", "MINIMAL", gtid, checksum):
            raise RuntimeError(f"unexpected MySQL logging configuration: {row}")
        return dict(version=version, format=fmt, image=image, gtid=actual_gtid, checksum=actual_checksum)

    def logs(self, name):
        p = docker("logs", "--tail", "8", name, check=False)
        return (p.stdout + p.stderr).strip()[-2000:]

    def require_running(self, name):
        state = json.loads(docker("inspect", "--format", "{{json .State}}", name).stdout)
        if not state["Running"]:
            if state["OOMKilled"] or state["ExitCode"] != 1:
                raise RuntimeError(f'{name} exited with {state["ExitCode"]}, OOMKilled={state["OOMKilled"]}')
            raise RuntimeError("exit code 1\n" + self.logs(name))

    def alive(self):
        self.require_running(self.app)

    def get(self, url):
        result = docker("exec", self.hook, "wget", "-T", "2", "-qO-", url, check=False)
        return json.loads(result.stdout) if result.returncode == 0 else None

    def calls(self):
        value = self.get("http://127.0.0.1:8000/")
        if value is None:
            raise RuntimeError("webhook recorder unavailable")
        return value

    def app_args(self, table=None, extra_database=None):
        database = {"url_env": "MYSQL_URL", "database": "cdc_matrix", "server_id": 901001,
                    **(extra_database or {})}
        config = {"database": database,
                  "dispatcher": {"worker_count": 1, "queue_size": 128, "max_retries": 0},
                  "server": {"enabled": True, "port": 8080}, "callback_host": "http://hook:8000"}
        (self.directory / "config.yaml").write_text(json.dumps(config))
        tasks = TASKS_YAML if table is None else json.dumps({"tasks": [
            {"task_id": "boundary", "table_name": table, "events": ["insert", "update", "delete"],
             "callback_url": "/" + table}]})
        (self.directory / "tasks.yaml").write_text(tasks)
        for filename in ("config.yaml", "tasks.yaml"):
            (self.directory / filename).chmod(0o644)
        return ["-v", f"{self.directory}/config.yaml:/app/config.yaml:ro",
                "-v", f"{self.directory}/tasks.yaml:/app/tasks.yaml:ro",
                "-e", "MYSQL_URL=mysql://cdc:" + self.cdc_pw + "@db:3306"]

    def spawn(self, table=None, extra_database=None):
        self.launch(self.app, "app", *self.app_args(table, extra_database), self.image)

    def start(self, table=None, extra_database=None):
        self.spawn(table, extra_database)
        self.wait_ready()

    def wait_ready(self):
        def ready():
            self.alive()
            state = self.get("http://app:8080/health")
            return state and state.get("status") == "UP"
        wait(ready, 40, "CDC readiness")

    def pause(self):
        docker("stop", "-t", "45", self.app)
        state = json.loads(docker("inspect", "--format", "{{json .State}}", self.app).stdout)
        if state["ExitCode"] != 0 or state["OOMKilled"]:
            raise RuntimeError(f'unclean stop: exit {state["ExitCode"]}, OOMKilled={state["OOMKilled"]}')

    def resume(self):
        docker("start", self.app)
        self.wait_ready()

    def stop(self, expect_clean=False):
        if self.app in self.containers:
            if expect_clean:
                self.pause()
            else:
                docker("stop", "-t", "45", self.app)
            self.drop_container(self.app)

    def wait_failed(self):
        code = docker("wait", self.app, timeout=25).stdout.strip()
        if code != "1":
            raise RuntimeError(f"expected consumer error exit 1, got {code}")
        return self.logs(self.app)


def exercise(tag, args):
    report = {"tag": tag, "cases": []}
    started = time.monotonic()
    with tempfile.TemporaryDirectory() as temp:
        env = Environment(temp, args.image)
        docker("network", "create", "--internal", env.name)
        try:
            report["server"] = env.boot("mysql:" + tag, args.gtid, args.checksum)
            if report["server"]["version"].split("-")[0] != tag:
                raise RuntimeError(f"unexpected server version {report['server']}")
            report["mysql_image"] = docker("image", "inspect", "mysql:" + tag, "--format", "{{index .RepoDigests 0}}").stdout.strip()
            env.start()
            report["cases"].extend(run_operations(env.sql, env.calls, env.alive))
            env.stop(expect_clean=all(case["status"] == "pass" for case in report["cases"]))
            env.start()
            report["cases"].extend(run_boundaries(env))
        except Exception as exc:
            report["error"] = str(exc)
        finally:
            env.cleanup()
    report["seconds"] = round(time.monotonic() - started, 1)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="pikachu-rs:local")
    parser.add_argument("--versions", nargs="+", default=VERSIONS)
    parser.add_argument("--gtid", choices=["ON", "OFF"], default="ON")
    parser.add_argument("--checksum", choices=["NONE", "CRC32"], default="CRC32")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = {"gtid": args.gtid, "checksum": args.checksum,
              "requested_versions": list(args.versions), "complete": False, "versions": [],
              "product_image_id": docker("image", "inspect", args.image, "--format", "{{.Id}}").stdout.strip()}
    for tag in args.versions:
        print("Starting MySQL", tag, flush=True)
        version = exercise(tag, args)
        report["versions"].append(version)
        report["complete"] = len(report["versions"]) == len(args.versions)
        print(json.dumps(version, ensure_ascii=False), flush=True)
        tmp = args.output.with_suffix(".tmp")
        tmp.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        tmp.replace(args.output)
    return int(any(v.get("error") or any(c["status"] != "pass" for c in v["cases"])
                   for v in report["versions"]))


if __name__ == "__main__":
    sys.exit(main())
