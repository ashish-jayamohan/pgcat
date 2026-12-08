"""Bounded local comparison; requires the same scratch DB as integration tests."""
import subprocess
import sys

import utils


def benchmark_config(port: int) -> str:
    return f"""
[general]
host = "127.0.0.1"
port = {port}
admin_username = "admin_user"
admin_password = "admin_pass"

[pools.registration]
pool_mode = "transaction"
query_parser_enabled = true
prepared_statements_cache_size = 100
plugin_hook_timeout = 1000

[pools.registration.users.0]
username = "sharding_user"
password = "sharding_user"
pool_size = 1

[pools.registration.shards.0]
servers = [["127.0.0.1", {utils.PG_PORT}, "primary"]]
database = "shard0"
"""


def main():
    binaries = sys.argv[1:]
    if not binaries:
        raise SystemExit("pass baseline and candidate pgcat binaries")
    port = utils.free_port()
    config = benchmark_config(port)
    for round_number in range(3):
        for binary in binaries:
            process = utils.PgcatProcess(config, port, binary=binary)
            try:
                process.start()
                for protocol in ("simple", "extended"):
                    result = subprocess.run(
                        [
                            "docker", "run", "--rm", "-i", "--network", "host",
                            "-e", "PGPASSWORD=sharding_user", "postgres:14",
                            "pgbench", "-h", "127.0.0.1", "-p", str(port),
                            "-U", "sharding_user", "-n", "-c", "8", "-j", "2",
                            "-T", "3", "-M", protocol, "-f", "/dev/stdin", "registration",
                        ],
                        input="SELECT 1;\n",
                        text=True,
                        capture_output=True,
                        check=True,
                    )
                    print(f"ROUND {round_number + 1} {binary} {protocol}", flush=True)
                    print(result.stdout, flush=True)
            finally:
                process.stop()


if __name__ == "__main__":
    main()
