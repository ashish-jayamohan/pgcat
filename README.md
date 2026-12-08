## PgCat: Nextgen PostgreSQL Pooler

[![CircleCI](https://circleci.com/gh/postgresml/pgcat/tree/main.svg?style=svg)](https://circleci.com/gh/postgresml/pgcat/tree/main)
<a href="https://discord.gg/DmyJP3qJ7U" target="_blank">
    <img src="https://img.shields.io/discord/1013868243036930099" alt="Join our Discord!" />
</a>

PostgreSQL pooler and proxy (like PgBouncer) with support for sharding, load balancing, failover and online resharding.

## Features

| **Feature** | **Status** | **Comments** |
|-------------|------------|--------------|
| Transaction pooling | **Stable** | Identical to PgBouncer with notable improvements for handling bad clients and abandoned transactions. |
| Session pooling | **Stable** | Identical to PgBouncer. |
| Multi-threaded runtime | **Stable** | Using Tokio asynchronous runtime, the pooler takes advantage of multicore machines. |
| Load balancing of read queries | **Stable** | Queries are automatically load balanced between replicas and the primary. |
| Failover | **Stable** | Queries are automatically rerouted around broken replicas, validated by regular health checks. |
| Admin database statistics | **Stable** | Pooler statistics and administration via the `pgbouncer` and `pgcat` databases. |
| Prometheus statistics | **Stable** | Statistics are reported via a HTTP endpoint for Prometheus. |
| SSL/TLS | **Stable** | Clients can connect to the pooler using TLS. Pooler can connect to Postgres servers using TLS. |
| Client/Server authentication | **Stable** | Clients can connect using MD5 authentication, supported by `libpq` and all Postgres client drivers. PgCat can connect to Postgres using MD5 and SCRAM-SHA-256. |
| Live configuration reloading | **Stable** | Identical to PgBouncer; all settings can be reloaded dynamically (except `host` and `port`). |
| Auth passthrough | **Stable** | MD5 password authentication can be configured to use an `auth_query` so no cleartext passwords are needed in the config file.|
| Sharding using extended SQL syntax | **Experimental** | Clients can dynamically configure the pooler to route queries to specific shards. |
| Sharding using comments parsing/Regex | **Experimental** | Clients can include shard information (sharding key, shard ID) in the query comments. |
| Automatic sharding | **Experimental** | PgCat can parse queries, detect sharding keys automatically, and route queries to the correct shard. |
| Online resharding | **Experimental** | Move a sharded pool's rows to new shards while clients keep using it, then switch the clients over. |
| Wasm modules | **Experimental** | A sandboxed `.wasm` module allows, refuses or rewrites statements, or picks a key's shard. Swapped on reload, sessions stay open. |
| Control plane | **Experimental** | `pgcatctl` has several PgCat instances run one config, and cuts a resharded pool over on all of them at once. |


## Status

PgCat is stable and used in production to serve hundreds of thousands of queries per second.

<table>
  <tr>
    <td>
      <a href="https://tech.instacart.com/adopting-pgcat-a-nextgen-postgres-proxy-3cf284e68c2f">
        <img src="./images/instacart.webp" height="70" width="auto">
      </a>
    </td>
    <td>
      <a href="https://postgresml.org/blog/scaling-postgresml-to-1-million-requests-per-second">
        <img src="./images/postgresml.webp" height="70" width="auto">
      </a>
    </td>
    <td>
      <a href="https://onesignal.com">
        <img src="./images/one_signal.webp" height="70" width="auto">
      </a>
    </td>
  </tr>
  <tr>
    <td>
      <a href="https://tech.instacart.com/adopting-pgcat-a-nextgen-postgres-proxy-3cf284e68c2f">
        Instacart
      </a>
    </td>
    <td>
      <a href="https://postgresml.org/blog/scaling-postgresml-to-1-million-requests-per-second">
        PostgresML
      </a>
    </td>
    <td>
      OneSignal
    </td>
  </tr>
</table>

Some features remain experimental and are being actively developed. They are optional and can be enabled through configuration.

## Deployment

See `Dockerfile` for example deployment using Docker. The pooler is configured to spawn 4 workers so 4 CPUs are recommended for optimal performance. That setting can be adjusted to spawn as many (or as little) workers as needed.

A Docker image is available from `docker pull ghcr.io/postgresml/pgcat:latest`. See our [Github packages repository](https://github.com/postgresml/pgcat/pkgs/container/pgcat).

For quick local example, use the Docker Compose environment provided:

```bash
docker-compose up

# In a new terminal:
PGPASSWORD=postgres psql -h 127.0.0.1 -p 6432 -U postgres -c 'SELECT 1'
```

### Config

See **[Configuration](https://github.com/levkk/pgcat/blob/main/CONFIG.md)**.

## Contributing

The project is being actively developed and looking for additional contributors and production deployments.

### Local development

1. Install Rust (latest stable will work great).
2. `cargo build --release` (to get better benchmarks).
3. Change the config in `pgcat.toml` to fit your setup (optional given next step).
4. Install Postgres and run `psql -f tests/sharding/query_routing_setup.sql` (user/password may be required depending on your setup)
5. `RUST_LOG=info ./target/release/pgcat` You're ready to go!

The standalone entry point and allocator live in `src/bin/pgcat.rs`, outside
the reusable library. Normal Cargo commands work without mode flags or a build
helper. See [plugin registration](docs/plugin-registration.md) for the embedding
API and external build-system wiring.

### Tests

When making substantial modifications to the protocol implementation, make sure to test them with pgbench:

```
pgbench -i -h 127.0.0.1 -p 6432 && \
pgbench -t 1000 -p 6432 -h 127.0.0.1 --protocol simple && \
pgbench -t 1000 -p 6432 -h 127.0.0.1 --protocol extended
```

See [sharding README](./tests/sharding/README.md) for sharding logic testing.

Additionally, all features are tested with Ruby, Python, and Rust unit and integration tests.

Run `cargo test` to run Rust unit tests.

Run the following commands to run Ruby and Python integration tests:

```
cd tests/docker/
docker compose up --exit-code-from main # This will also produce coverage report under ./cov/
```

### Docker-based local development

You can open a Docker development environment where you can debug tests easier. Run the following command to spin it up:

```
./dev/script/console
```

This will open a terminal in an environment similar to that used in tests. In there, you can compile the pooler, run tests, do some debugging with the test environment, etc. Objects compiled inside the container (and bundled gems) will be placed in `dev/cache` so they don't interfere with what you have on your machine.

## Usage

### Session mode
In session mode, a client talks to one server for the duration of the connection. Prepared statements, `SET`, and advisory locks are supported. In terms of supported features, there is very little if any difference between session mode and talking directly to the server.

To use session mode, change `pool_mode = "session"`.

### Transaction mode
In transaction mode, a client talks to one server for the duration of a single transaction; once it's over, the server is returned to the pool. Prepared statements, `SET`, and advisory locks are not supported; alternatives are to use `SET LOCAL` and `pg_advisory_xact_lock` which are scoped to the transaction.

This mode is enabled by default.

### Startup parameters
The settings a client connects with, as startup parameters (`DateStyle`, `TimeZone`, asyncpg's `server_settings`, ...) or in `options` (`PGOPTIONS`, `options=-c geqo=off -c statement_timeout=5min`), are the client's in either pool mode, as on Postgres. pgcat reads `options` as Postgres does (`-c name=value`, `-cname=value`, `--name=value`, a backslash escaping the next character, a startup parameter winning over the same setting in `options`), and sets the settings on each server connection it gives the client, resetting those the connection's last client had. pgcat's own statements on pooled connections (two-phase commit recovery, resharding, loading the schema, shadow reads) run without them, and with the pool's own `client_encoding`, `DateStyle`, `TimeZone`, `standard_conforming_strings` and `application_name`.

These differ from Postgres:
- Every startup parameter but `user`, `database`, `options` and `replication` (and the protocol's `_pq_.` ones) is a setting, as on Postgres.
- A connection is refused with a setting pgcat sets itself (`role`, `session_authorization`, the pool's `identity_tenant_parameter`), with `options` Postgres can't read (`-c` without `name=value`, an argument that isn't a switch), or with a name in `options` that isn't plain ASCII letters, digits, `_`, `.` and `$`, or is longer than 63 bytes. Such a name as a startup parameter of its own is ignored.
- Ignored, with a warning in pgcat's log: Postgres's other switches in `options` (`-e`, `-B 64`, `-S 1024`, ...); settings Postgres reads only when a session starts (`log_connections`, `session_preload_libraries`, ...); `transaction_isolation`, `transaction_read_only` and `transaction_deferrable`, which are for one transaction (`default_transaction_isolation` and the like do apply); and `idle_session_timeout`, which would close the server connection while it waits in the pool.
- A setting the server refuses (a bad value, an unknown name, a superuser-only setting) closes the session at its first statement, with the server's error, if it came in `options`; Postgres refuses it at connect. If it came as a startup parameter of its own, as drivers send them, it's ignored, with a warning in pgcat's log, and the client's other settings apply.
- `extra_float_digits` above 0 (pgjdbc sends 2 or 3) isn't set on Postgres 12 and later, which shows floats the same for any value above 0 as for its default, 1. pgcat doesn't check the server's own default: on a server configured with `extra_float_digits` at 0 or less, such a client gets the server's value, and fewer digits than on Postgres.
- In transaction mode, a client's own `SET` of a setting pgcat doesn't track (all but `client_encoding`, `DateStyle`, `TimeZone`, `standard_conforming_strings` and `application_name`) lasts until the end of its transaction, after which the setting is back to the client's startup value.

`RESET`, `RESET ALL`, `DISCARD ALL`, `SET ... TO DEFAULT` and `SET TIME ZONE LOCAL` return a setting to the client's startup value, as on Postgres, once the client is out of its transaction: pgcat sets it again before the `ReadyForQuery` that ends the transaction, or the statement or batch outside one. `SET LOCAL ... TO DEFAULT` behaves as on Postgres. Where this differs:
- Inside the transaction (or the batch), the setting has the server's default. Npgsql sends `DISCARD ALL` in the same batch as the first query on a reused connection, so that query runs with the server's defaults.
- A custom setting such as `app.user_id` from `options` is empty after `RESET ALL` or `DISCARD ALL`, as Postgres can't tell pgcat it was reset rather than set to `''`. In transaction mode the next checkout sets it again, so the next transaction sees it; in session mode it stays empty for the rest of the session.
- A startup value the server no longer accepts (a text search configuration dropped since, say) stays reset, with a warning in pgcat's log; the session goes on.
- A `RESET` a sharded pool sends to every shard isn't followed by this: the server's default holds until the next checkout (in session mode, for the rest of the session).

### Load balancing of read queries
All queries are load balanced against the configured servers using either the random or least open connections algorithms. The most straightforward configuration example would be to put this pooler in front of several replicas and let it load balance all queries.

If the configuration includes a primary and replicas, the queries can be separated with the built-in query parser. The query parser, which is Postgres's own (the `pg_query` crate), will interpret the query and route all `SELECT` queries to a replica, while all other queries including explicit transactions will be routed to the primary.

#### Query parser
The query parser will do its best to determine where the query should go, but sometimes that's not possible. In that case, the client can select which server it wants using this custom SQL syntax:

```sql
-- To talk to the primary for the duration of the next transaction:
SET SERVER ROLE TO 'primary';

-- To talk to the replica for the duration of the next transaction:
SET SERVER ROLE TO 'replica';

-- Let the query parser decide
SET SERVER ROLE TO 'auto';

-- Pick any server at random
SET SERVER ROLE TO 'any';

-- Reset to default configured settings
SET SERVER ROLE TO 'default';
```

The setting will persist until it's changed again or the client disconnects.

By default, all queries are routed to the first available server; `default_role` setting controls this behavior.

### Failover
All servers are checked with a `;` (very fast) query before being given to a client. Additionally, the server health is monitored with every client query that it processes. If the server is not reachable, it will be banned and cannot serve any more transactions for the duration of the ban. The queries are routed to the remaining servers. If all servers become banned, the ban list is cleared: this is a safety precaution against false positives. The primary can never be banned.

The ban time can be changed with `ban_time`. The default is 60 seconds.

### Sharding
We use the `PARTITION BY HASH` hashing function, the same as used by Postgres for declarative partitioning. This allows to shard the database using Postgres partitions and place the partitions on different servers (shards). Both read and write queries can be routed to the shards using this pooler.

#### Extended syntax
To route queries to a particular shard, we use this custom SQL syntax:

```sql
-- To talk to a shard explicitly
SET SHARD TO '1';

-- To let the pooler choose based on a value
SET SHARDING KEY TO '1234';
```

The active shard will last until it's changed again or the client disconnects. By default, the queries are routed to shard 0.

For hash function implementation, see `src/sharding.rs` and `tests/sharding/partition_hash_test_setup.sql`.


##### ActiveRecord/Rails

```ruby
class User < ActiveRecord::Base
end

# Metadata will be fetched from shard 0
ActiveRecord::Base.establish_connection

# Grab a bunch of users from shard 1
User.connection.execute "SET SHARD TO '1'"
User.take(10)

# Using id as the sharding key
User.connection.execute "SET SHARDING KEY TO '1234'"
User.find_by_id(1234)

# Using geographical sharding
User.connection.execute "SET SERVER ROLE TO 'primary'"
User.connection.execute "SET SHARDING KEY TO '85'"
User.create(name: "test user", email: "test@example.com", zone_id: 85)

# Let the query parser figure out where the query should go.
# We are still on shard = hash(85) % shards.
User.connection.execute "SET SERVER ROLE TO 'auto'"
User.find_by_email("test@example.com")
```

##### Raw SQL

```sql
-- Grab a bunch of users from shard 1
SET SHARD TO '1';
SELECT * FROM users LIMIT 10;

-- Find by id
SET SHARDING KEY TO '1234';
SELECT * FROM USERS WHERE id = 1234;

-- Writing in a primary/replicas configuration.
SET SHARDING ROLE TO 'primary';
SET SHARDING KEY TO '85';
INSERT INTO users (name, email, zome_id) VALUES ('test user', 'test@example.com', 85);

SET SERVER ROLE TO 'auto'; -- let the query router figure out where the query should go
SELECT * FROM users WHERE email = 'test@example.com'; -- shard setting lasts until set again; we are reading from the primary
```

#### With comments
Issuing queries to the pooler can cause additional latency. To reduce its impact, it's possible to include sharding information inside SQL comments sent via the query. This is reasonably easy to implement with ORMs like [ActiveRecord](https://api.rubyonrails.org/classes/ActiveRecord/QueryMethods.html#method-i-annotate) and [SQLAlchemy](https://docs.sqlalchemy.org/en/20/core/events.html#sql-execution-and-connection-events).

```
/* shard_id: 5 */ SELECT * FROM foo WHERE id = 1234;

/* sharding_key: 1234 */ SELECT * FROM foo WHERE id = 1234;
```

#### Automatic query parsing
PgCat can parse SQL queries with Postgres's own parser (the `pg_query` crate) and extract the sharding key. This is configurable with the `automatic_sharding_key` setting. The key can be a whole number, a UUID or text (`sharding_key_type`). This feature is still experimental, but it's the ideal implementation for sharding, requiring no client modifications.

### Statistics reporting

The stats are very similar to what PgBouncer reports and the names are kept to be comparable. They are accessible by querying the admin database `pgcat`, and `pgbouncer` for compatibility.

```
psql -h 127.0.0.1 -p 6432 -d pgbouncer -c 'SHOW DATABASES'
```

Additionally, Prometheus statistics are available at `/metrics` via HTTP.

The same server answers readiness probes at `/ready`: 503 until every shard of every pool has a server (primary or replica) with its `min_pool_size` connections open, 200 from then on, and 503 again once a graceful shutdown (SIGINT) starts draining clients.

We also have a [basic Grafana dashboard](https://github.com/postgresml/pgcat/blob/main/grafana_dashboard.json) based on Prometheus metrics that you can import into Grafana and build on it or use it for monitoring.

### Live configuration reloading

The config can be reloaded by sending a `kill -s SIGHUP` to the process or by querying `RELOAD` to the admin database. All settings except the `host` and `port` can be reloaded without restarting the pooler, including sharding and replicas configurations.

### Online resharding

A sharded pool can move to another set of shards without downtime: list the new shards in the pool's `reshard` section, `RESHARD START` copies the rows and follows the changes, and `RESHARD CUTOVER` moves the clients, which wait a moment. See [Moving a pool to new shards](CONFIG.md#moving-a-pool-to-new-shards) for the steps and the limits.

### Wasm modules

Built with `--features wasm`, PgCat runs `.wasm` modules: as a plugin (`[plugins.wasm]`) that allows, refuses or rewrites a pool's statements, and as a pool's `sharding_function`. A module can't reach files, the network or the clock, and one that loops or crashes fails its own statement only. See [Wasm modules](docs/wasm-modules.md).

### Control plane

With `control_port` set, each instance serves an API that the `pgcatctl` binary uses to run several instances as one: `pgcatctl push` has all of them run a config file (and the `.wasm` modules it names) once every one accepts it, and `pgcatctl cutover` moves a resharded pool's clients on all of them at once. See [the control plane](docs/control-plane.md).

## License

PgCat is free and open source, released under the MIT license.

## Contributors

Many thanks to our amazing contributors!

<a href = "https://github.com/postgresml/pgcat/graphs/contributors">
  <img src = "https://contrib.rocks/image?repo=postgresml/pgcat"/>
</a>
