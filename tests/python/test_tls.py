import json
import os
import socket
import subprocess

import psycopg2
import pytest

import utils

CERTIFICATE = os.path.abspath(".circleci/server.cert")
KEY = os.path.abspath(".circleci/server.key")


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def config(port, certificate=CERTIFICATE, key=KEY):
    return f"""
[general]
host = "127.0.0.1"
port = {port}
admin_username = "admin_user"
admin_password = "admin_pass"
tls_certificate = {json.dumps(certificate)}
tls_private_key = {json.dumps(key)}

[pools.sharded_db.users.0]
username = "sharding_user"
password = "sharding_user"
pool_size = 2

[pools.sharded_db.shards.0]
servers = [["127.0.0.1", 5432, "primary"]]
database = "shard0"
"""


def start_fails(toml):
    process = utils.PgcatProcess(toml, 0)
    try:
        result = subprocess.run(
            [utils.PGCAT_BINARY, process.config_file.name],
            env=dict(os.environ, LOG_LEVEL="info", NO_COLOR="true"),
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except subprocess.TimeoutExpired as err:
        pytest.fail(f"pgcat kept running:\n{err.stdout[-2000:]}")
    output = result.stdout + result.stderr
    # exitcode::CONFIG
    assert result.returncode == 78, output
    return output


@pytest.mark.parametrize("sslmode", ["require", "prefer"])
def test_a_client_gets_tls_with_the_test_certificate(sslmode):
    port = free_port()
    process = utils.PgcatProcess(config(port), port).start()
    try:
        conn = psycopg2.connect(
            f"postgres://sharding_user:sharding_user@127.0.0.1:{port}/sharded_db?sslmode={sslmode}",
            connect_timeout=5,
        )
        try:
            # prefer would quietly fall back to plaintext if the handshake failed.
            assert conn.info.ssl_in_use
            cur = conn.cursor()
            cur.execute("SELECT 1")
            assert cur.fetchone() == (1,)
        finally:
            conn.close()
    finally:
        process.stop()


def test_pgcat_refuses_to_start_with_a_key_rustls_cannot_read(tmp_path):
    # A PKCS#8 key under a PKCS#1 label: its PEM section parses, the key doesn't.
    with open(KEY) as f:
        mislabelled = f.read().replace("PRIVATE KEY", "RSA PRIVATE KEY")
    key = tmp_path / "server.key"
    key.write_text(mislabelled)
    output = start_fails(config(free_port(), key=str(key)))
    assert "TLS is incorrectly configured" in output, output


def test_pgcat_refuses_to_start_with_a_key_file_without_a_key():
    output = start_fails(config(free_port(), key=CERTIFICATE))
    assert "no private key found" in output, output


def test_a_key_replaced_with_one_rustls_cannot_read_is_logged(tmp_path):
    # The key is read for each TLS connection, not only when the config is.
    key = tmp_path / "server.key"
    with open(KEY) as f:
        good = f.read()
    key.write_text(good)
    port = free_port()
    process = utils.PgcatProcess(config(port, key=str(key)), port).start()
    try:
        key.write_text(good.replace("PRIVATE KEY", "RSA PRIVATE KEY"))
        with pytest.raises(psycopg2.OperationalError):
            psycopg2.connect(
                f"postgres://sharding_user:sharding_user@127.0.0.1:{port}/sharded_db?sslmode=require",
                connect_timeout=5,
            )
        assert "TLS is incorrectly configured" in process.logs()
    finally:
        process.stop()
