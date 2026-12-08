import glob
import hashlib
import os
import pathlib
import random
import re
import shutil
import signal
import socket
import struct
import subprocess
import time
from typing import Tuple
import tempfile

import psutil
import psycopg2
import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
PGCAT_HOST = "127.0.0.1"
PGCAT_PORT = "6432"
PG_HOST = "127.0.0.1"
PG_PORT = int(os.environ.get("PGCAT_TEST_PG_PORT", "5432"))
PG_SUPERUSER = os.environ.get("PGCAT_TEST_PG_SUPERUSER", "postgres")
PG_SUPERUSER_PASSWORD = os.environ.get("PGCAT_TEST_PG_SUPERUSER_PASSWORD", "postgres")
MIN_PSQL_MAJOR = 18


def _pgcat_start(config_path: str):
    pg_cat_send_signal(signal.SIGTERM)
    os.system(f'"{REPO_ROOT / "target/debug/pgcat"}" {config_path} &')
    time.sleep(2)


def pgcat_start():
    _pgcat_start(config_path=str(REPO_ROOT / ".circleci/pgcat.toml"))


def pgcat_generic_start(config: str):
    tmp = tempfile.NamedTemporaryFile()
    with open(tmp.name, 'w') as f:
        f.write(config)
    _pgcat_start(config_path=tmp.name)


def glauth_send_signal(signal: signal.Signals):
    try:
        for proc in psutil.process_iter(["pid", "name"]):
            if proc.name() == "glauth":
                os.kill(proc.pid, signal)
    except Exception as e:
        # The process can be gone when we send this signal
        print(e)

    if signal == signal.SIGTERM:
        # Returns 0 if pgcat process exists
        time.sleep(2)
        if not os.system('pgrep glauth'):
            raise Exception("glauth not closed after SIGTERM")


def pg_cat_send_signal(signal: signal.Signals):
    try:
        for proc in psutil.process_iter(["pid", "name"]):
            if "pgcat" == proc.name():
                os.kill(proc.pid, signal)
    except Exception as e:
        # The process can be gone when we send this signal
        print(e)

    if signal == signal.SIGTERM:
        # Returns 0 if pgcat process exists
        time.sleep(2)
        if not os.system('pgrep pgcat'):
            raise Exception("pgcat not closed after SIGTERM")


def connect_db(
    autocommit: bool = True,
    admin: bool = False,
) -> Tuple[psycopg2.extensions.connection, psycopg2.extensions.cursor]:

    if admin:
        user = "admin_user"
        password = "admin_pass"
        db = "pgcat"
    else:
        user = "sharding_user"
        password = "sharding_user"
        db = "sharded_db"

    conn = psycopg2.connect(
        f"postgres://{user}:{password}@{PGCAT_HOST}:{PGCAT_PORT}/{db}?application_name=testing_pgcat",
        connect_timeout=2,
    )
    conn.autocommit = autocommit
    cur = conn.cursor()

    return (conn, cur)

def connect_db_trust(
    autocommit: bool = True,
    admin: bool = False,
) -> Tuple[psycopg2.extensions.connection, psycopg2.extensions.cursor]:

    if admin:
        user = "admin_user"
        db = "pgcat"
    else:
        user = "sharding_user"
        db = "sharded_db"

    conn = psycopg2.connect(
        f"postgres://{user}@{PGCAT_HOST}:{PGCAT_PORT}/{db}?application_name=testing_pgcat",
        connect_timeout=2,
    )
    conn.autocommit = autocommit
    cur = conn.cursor()

    return (conn, cur)


def cleanup_conn(conn: psycopg2.extensions.connection, cur: psycopg2.extensions.cursor):
    cur.close()
    conn.close()


# PGCAT_BINARY runs PgcatProcess tests against another build of the server,
# such as an embedding executable, as test_cancellation.py already allows. The
# shared pgcat helpers on 6432 above always run ./target/debug/pgcat.
PGCAT_BINARY = os.environ.get("PGCAT_BINARY", str(REPO_ROOT / "target/debug/pgcat"))

# Freshly linked debug binaries (~430 MB with DWARF) can take 15-40s on their
# first execve on macOS while the OS verifies the binary before main() runs;
# real startup errors exit immediately and are caught by poll() within 0.1s.
PGCAT_START_TIMEOUT = 60.0


class PgcatProcess:
    """A pgcat process with its own config and port, for tests that need
    plugins configured. It doesn't touch the shared pgcat on 6432."""

    def __init__(
        self,
        config: str,
        port: int,
        log_level: str = "info",
        binary: str = PGCAT_BINARY,
        env: dict = None,
    ):
        self.port = port
        self.env = env or {}
        self.config_file = tempfile.NamedTemporaryFile("w", suffix=".toml", delete=False)
        self.log_file = tempfile.NamedTemporaryFile("w+", suffix=".log", delete=False)
        self.log_level = log_level
        self.binary = binary
        self.write_config(config)
        self.process = None

    def write_config(self, config: str):
        with open(self.config_file.name, "w") as f:
            f.write(config)

    def start(self, timeout: float = PGCAT_START_TIMEOUT):
        env = dict(os.environ, LOG_LEVEL=self.log_level, NO_COLOR="true", **self.env)
        self.process = subprocess.Popen(
            [self.binary, self.config_file.name],
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
            env=env,
        )
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise Exception("pgcat exited early:\n" + self.logs())
            try:
                socket.create_connection((PGCAT_HOST, self.port), timeout=0.2).close()
                return self
            except OSError:
                time.sleep(0.1)
        self.stop()
        raise Exception("pgcat did not start:\n" + self.logs())

    def reload(self):
        self.process.send_signal(signal.SIGHUP)
        time.sleep(0.5)

    def stop(self):
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self.process = None

    def logs(self) -> str:
        with open(self.log_file.name) as f:
            return f.read()

    def dsn(self, db: str, user: str = "sharding_user", password: str = "sharding_user") -> str:
        return f"postgres://{user}:{password}@{PGCAT_HOST}:{self.port}/{db}?application_name=testing_pgcat"


def raw_connection(port: int, db: str, wrap=lambda sock: sock, timeout=None):
    """A protocol-level connection to pgcat as sharding_user, authenticated,
    ready for queries. Returns the socket and a function reading one message.
    `wrap` can replace the socket, for example to change how it sends.
    `timeout` bounds each socket operation, from the startup on."""
    sock = wrap(socket.create_connection((PGCAT_HOST, port), timeout=timeout))
    params = f"user\0sharding_user\0database\0{db}\0\0".encode()
    sock.sendall(struct.pack("!ii", 8 + len(params), 196608) + params)

    def message():
        code, length = struct.unpack("!ci", recv_exactly(sock, 5))
        return code, recv_exactly(sock, length - 4)

    code, body = message()
    assert code == b"R" and struct.unpack("!i", body[:4])[0] == 5, (code, body)
    inner = hashlib.md5(b"sharding_usersharding_user").hexdigest().encode()
    password = b"md5" + hashlib.md5(inner + body[4:8]).hexdigest().encode() + b"\0"
    sock.sendall(b"p" + struct.pack("!i", 4 + len(password)) + password)
    while message()[0] != b"Z":
        pass
    return sock, message


def admin_reload(port: int, timeout: float = 10.0):
    """Run RELOAD on a separate admin connection (simple protocol) and return
    once pgcat reports the command complete and ReadyForQuery. The whole
    exchange (connect, every send, every receive) shares one monotonic
    deadline of `timeout` seconds."""
    deadline = time.monotonic() + timeout

    def remaining():
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError(f"admin RELOAD exceeded {timeout}s")
        return left

    sock = socket.create_connection((PGCAT_HOST, port), timeout=remaining())
    try:

        def send(data):
            sock.settimeout(remaining())
            sock.sendall(data)

        def read(n):
            data = b""
            while len(data) < n:
                sock.settimeout(remaining())
                chunk = sock.recv(n - len(data))
                if not chunk:
                    raise ConnectionError("closed")
                data += chunk
            return data

        def message():
            code, length = struct.unpack("!ci", read(5))
            return code, read(length - 4)

        params = b"user\0admin_user\0database\0pgcat\0\0"
        send(struct.pack("!ii", 8 + len(params), 196608) + params)
        code, body = message()
        assert code == b"R" and struct.unpack("!i", body[:4])[0] == 5, (code, body)
        inner = hashlib.md5(b"admin_passadmin_user").hexdigest().encode()
        password = b"md5" + hashlib.md5(inner + body[4:8]).hexdigest().encode() + b"\0"
        send(b"p" + struct.pack("!i", 4 + len(password)) + password)
        while True:
            code, body = message()
            assert code != b"E", body
            if code == b"Z":
                break
        send(frontend(b"Q", b"RELOAD\0"))
        completed = False
        while True:
            code, body = message()
            assert code != b"E", body
            if code == b"C":
                assert body == b"RELOAD\0", body
                completed = True
            if code == b"Z":
                break
        assert completed, "RELOAD did not report CommandComplete"
    finally:
        sock.close()


def recv_exactly(sock, n):
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise ConnectionError("closed")
        data += chunk
    return data


def frontend(code, body):
    return code + struct.pack("!i", 4 + len(body)) + body


def error_fields(body):
    """An ErrorResponse's fields by their one-letter code, e.g. "C" for the SQLSTATE."""
    return {field[:1].decode(): field[1:].decode() for field in body.rstrip(b"\0").split(b"\0")}


def closed(sock):
    """Whether the peer closed `sock`, waiting at most the socket's timeout."""
    return sock.recv(1) == b""


_picked_ports: set[int] = set()


def free_port(host: str = PGCAT_HOST, max_port: int = 32767) -> int:
    """Return an unused TCP port on `host` below the Linux ephemeral range.

    Picks a random bindable port in 10000..max_port (default 32767, which also
    fits i16 config fields like `prometheus_exporter_port`) and records it so
    the same process never hands out the same port twice.
    """
    for _ in range(200):
        candidate = random.randint(10000, max_port)
        if candidate in _picked_ports:
            continue
        with socket.socket() as sock:
            try:
                sock.bind((host, candidate))
            except OSError:
                continue
            _picked_ports.add(candidate)
            return candidate
    raise RuntimeError(f"could not find a free port <= {max_port}")


def pg_bin() -> str:
    """Locate the Postgres server binary directory containing initdb, pg_ctl, and postgres."""
    found = [os.environ.get("PG_BIN"), os.path.dirname(shutil.which("pg_ctl") or "")]
    if pg_config := shutil.which("pg_config"):
        found.append(
            subprocess.run([pg_config, "--bindir"], capture_output=True, text=True).stdout.strip()
        )
    found += sorted(glob.glob("/usr/lib/postgresql/*/bin")) + sorted(
        glob.glob("/opt/homebrew/opt/postgresql@*/bin")
    )
    for directory in filter(None, found):
        if all(
            os.path.exists(os.path.join(directory, tool))
            for tool in ("initdb", "pg_ctl", "postgres")
        ):
            return directory
    pytest.fail(
        "needs the Postgres server (initdb, pg_ctl, postgres): set PG_BIN to its bin directory"
    )


def wait_for(condition, seconds: float = 10):
    """Poll `condition()` until it returns a truthy value or `seconds` elapse."""
    deadline = time.time() + seconds
    while not (found := condition()):
        assert time.time() < deadline, "timed out"
        time.sleep(0.05)
    return found


def psql_major(binary: str) -> int:
    out = subprocess.run([binary, "--version"], capture_output=True, text=True)
    match = re.search(r"(\d+)\.", out.stdout)
    return int(match.group(1)) if match else 0


def find_psql(min_major: int = 0) -> str | None:
    """Find a psql binary, honoring PGCAT_TEST_PSQL and an optional minimum major version."""
    # An explicit choice (as in CI) must satisfy min_major; skipping would hide the suite.
    chosen = os.environ.get("PGCAT_TEST_PSQL")
    if chosen:
        if min_major and psql_major(chosen) < min_major:
            raise RuntimeError(f"PGCAT_TEST_PSQL={chosen} is not psql {min_major}+")
        return chosen
    candidates = sorted(
        (str(p) for p in pathlib.Path("/usr/lib/postgresql").glob("*/bin/psql")),
        key=lambda p: int(pathlib.Path(p).parts[-3]),
        reverse=True,
    )
    if pg_bin_env := os.environ.get("PG_BIN"):
        candidates.append(os.path.join(pg_bin_env, "psql"))
    candidates.append(shutil.which("psql"))
    for candidate in filter(None, candidates):
        if os.path.exists(candidate) and psql_major(candidate) >= min_major:
            return candidate
    return None


class TempPostgres:
    """A standalone Postgres cluster in a temporary directory for isolated tests."""

    def __init__(
        self,
        conf: str = "",
        prefix: str = "pgcat-pg-",
        superuser: str = PG_SUPERUSER,
        user: str = "sharding_user",
        init_sql=None,
    ):
        self.bin = pg_bin()
        self.data = tempfile.mkdtemp(prefix=prefix)
        self.port = free_port()
        self.superuser = superuser
        self.user = user
        try:
            self.pg(
                "initdb",
                "-D",
                self.data,
                "-U",
                superuser,
                "--auth=trust",
                "--locale=C",
                "-E",
                "UTF8",
            )
            with open(os.path.join(self.data, "postgresql.conf"), "a") as conf_file:
                conf_file.write(
                    f"listen_addresses = '{PG_HOST}'\n"
                    f"port = {self.port}\n"
                    "unix_socket_directories = ''\n"
                )
                if conf:
                    conf_file.write(conf.format(port=self.port, host=PG_HOST))
            self.start()
            with self.connect("postgres", user=superuser) as admin:
                self.version = admin.info.server_version
                for sql in init_sql or ():
                    admin.execute(sql)
        except BaseException:
            self.remove()
            raise

    def pg(self, tool: str, *args: str):
        done = subprocess.run(
            [os.path.join(self.bin, tool), *args], capture_output=True, text=True
        )
        assert done.returncode == 0, (
            f"{tool} failed ({done.returncode}):\n{done.stdout}{done.stderr}"
        )

    def start(self):
        self.pg("pg_ctl", "-D", self.data, "-l", os.path.join(self.data, "log"), "-w", "start")

    def crash(self):
        """Forcefully kill the postmaster and its child processes with SIGKILL."""
        with open(os.path.join(self.data, "postmaster.pid")) as pid_file:
            postmaster = int(pid_file.readline())
        subprocess.run(["pkill", "-9", "-P", str(postmaster)])
        os.kill(postmaster, signal.SIGKILL)
        wait_for(
            lambda: subprocess.run(["kill", "-0", str(postmaster)], capture_output=True).returncode
        )

    def connect(self, dbname: str, user: str | None = None, password: str | None = None, **kwargs):
        import psycopg

        user = self.user if user is None else user
        password = user if password is None else password
        kwargs.setdefault("autocommit", True)
        return psycopg.connect(
            host=PG_HOST,
            port=self.port,
            user=user,
            password=password,
            dbname=dbname,
            **kwargs,
        )

    def remove(self):
        subprocess.run(
            [os.path.join(self.bin, "pg_ctl"), "-D", self.data, "-m", "immediate", "stop"],
            capture_output=True,
        )
        shutil.rmtree(self.data, ignore_errors=True)
