# PgCat Configurations
## `general` Section

### host
```
path: general.host
default: "0.0.0.0"
```

What IP to run on, 0.0.0.0 means accessible from everywhere.

### port
```
path: general.port
default: 6432
```

Port to run on, same as PgBouncer used in this example.

### enable_prometheus_exporter
```
path: general.enable_prometheus_exporter
default: true
```

Whether to enable prometheus exporter or not. The exporter also serves the `/ready` readiness probe.

### prometheus_exporter_port
```
path: general.prometheus_exporter_port
default: 9930
```

Port at which prometheus exporter listens on.

### connect_timeout
```
path: general.connect_timeout
default: 1000 # milliseconds
```

How long the client waits to obtain a server connection before aborting (ms). Must be greater than 0.
This is similar to PgBouncer's `query_wait_timeout`.
The client then gets an ERROR `could not get connection from the pool` with SQLSTATE `53300` (too_many_connections), and its connection stays usable.
An extended-protocol batch waiting at a Sync or Flush is dropped, and never runs.
After a Flush no ReadyForQuery is sent, and extended-protocol messages are discarded until the next Sync, which answers with one ReadyForQuery.

### idle_timeout
```
path: general.idle_timeout
default: 30000 # milliseconds
```

How long an idle connection with a server is left open (ms). Must be greater than 0.

### server_lifetime
```
path: general.server_lifetime
default: 86400000 # 24 hours
```

Max connection lifetime before it's closed, even if actively used. Must be greater than 0.

### server_round_robin
```
path: general.server_round_robin
default: false
```

Whether to use round robin for server selection or not.

### server_tls
```
path: general.server_tls
default: false
```

Whether to use TLS for server connections or not.

### verify_server_certificate
```
path: general.verify_server_certificate
default: false
```

Whether to verify server certificate or not.

### verify_config
```
path: general.verify_config
default: true
```

Whether to verify config or not.

### idle_client_in_transaction_timeout
```
path: general.idle_client_in_transaction_timeout
default: 0 # milliseconds
```

How long a client is allowed to be idle while in a transaction (ms).

### healthcheck_timeout
```
path: general.healthcheck_timeout
default: 1000 # milliseconds
```

How much time to give the health check query to return with a result (ms). Must be greater than 0.

### healthcheck_delay
```
path: general.healthcheck_delay
default: 30000 # milliseconds
```

How long to keep connection available for immediate re-use, without running a healthcheck query on it

### shutdown_timeout
```
path: general.shutdown_timeout
default: 60000 # milliseconds
```

How much time to give clients during shutdown before forcibly killing client connections (ms). pgcat uses the value in effect when it receives SIGINT, including one set by a reload. A reload after SIGINT doesn't change it.

### shutdown_drain_spread
```
path: general.shutdown_drain_spread
default: 0 # milliseconds
```

On SIGINT, close each idle client after a random delay between 0 and this value, instead of closing them all at once. This spreads their reconnects to other instances over the window. Must be less than `shutdown_timeout`. 0 closes idle clients right away.

Each client gets a FATAL `terminating connection due to administrator command` before pgcat closes it. Its SQLSTATE is `PS001` when pgcat forwarded nothing the client sent after its last ReadyForQuery, so none of it ran and the client can send it again on a new connection. A non-admin client that connects after SIGINT gets `PS001` too. If pgcat did forward something since, as when it let a server connection go mid-exchange, or a plugin hook's query was cut off or lost the server, the SQLSTATE is `08006` instead: what ran may have had effects. Before `PS001`, pgcat sent this error with SQLSTATE `58000`.

### ban_time
```
path: general.ban_time
default: 60 # seconds
```

How long to ban a server if it fails a health check (seconds).

### log_client_connections
```
path: general.log_client_connections
default: false
```

If we should log client connections

### log_client_disconnections
```
path: general.log_client_disconnections
default: false
```

If we should log client disconnections

### autoreload
```
path: general.autoreload
default: 15000 # milliseconds
```

When set, PgCat automatically reloads its configurations at the specified interval (in milliseconds) if it detects changes in the configuration file. The default interval is 15000 milliseconds or 15 seconds. Must be greater than 0.

### worker_threads
```
path: general.worker_threads
default: 5
```

Number of worker threads the Runtime will use (4 by default). Must be greater than 0.

### node_id
```
path: general.node_id
default: 0
```

This instance's number, from 0 to 63, in the ids of `pgcat.next_id()`. Give each PgCat instance
in front of the same databases its own: two with the same number can return the same id.

`pgcat --node-id <n>` (or the environment variable `NODE_ID`) sets it instead of the file, for
instances that share one config file: see [the control plane](docs/control-plane.md).

`SELECT pgcat.next_id()` is answered by PgCat, not by a server, with a new `bigint` for a row of
a sharded table. A sequence of each shard's gives the same numbers on every shard; these ids are
the same on none. An id is the milliseconds since 2020 (41 bits), a sequence number within the
millisecond, and the `node_id` (6 bits), so an instance's later ids are greater.

- `SELECT pgcat.next_id()`, or `pgcat.next_id(64)`: 16 bits of sequence number, 63 bits in all.
- `SELECT pgcat.next_id(53)`: 6 bits of sequence number, 53 bits in all, which a JavaScript
  `Number` holds exactly.

What to know:

- The statement has to be on its own, as a simple query or a prepared statement. PgCat doesn't
  see a call inside another statement (`INSERT ... VALUES (pgcat.next_id())`): the server gets it,
  and has no such function.
- An id says nothing of the shard its row is on.
- More ids in a millisecond than its sequence numbers (65536, or 64 of the 53 bit ids) take the
  next millisecond's, so a long burst runs ahead of the clock. An instance restarted within that
  lead, or after its clock was set back, could return an id again.

### plugin_hook_concurrency
```
path: general.plugin_hook_concurrency
default: 256
```

Most plugin hooks that may run at once in the whole process. A hook that finds none free waits
within its pool's `plugin_hook_timeout`. Read when pgcat starts.

### trace_sample_ratio
```
path: general.trace_sample_ratio
default: 0.0
```

The share of traced requests whose statements pgcat records as spans, from 0 to 1. Reloadable. 0 turns
statement tracing off and records nothing; if pgcat starts at 0, no exporter is created. Once tracing
has been on, setting it back to 0 stops new spans but keeps the exporter until restart.

A client joins a statement to its trace with a leading [sqlcommenter](https://google.github.io/sqlcommenter/)
comment carrying a [W3C traceparent](https://www.w3.org/TR/trace-context/#traceparent-header):

```sql
/*application='api',traceparent='00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01'*/ SELECT ...
```

pgcat reads only `traceparent` (version `00`, lowercase hex, as the comment's only traceparent), and
only from a comment at the very start of a simple Query or of a Parse; a trailing comment is not read.
Most sqlcommenter implementations append the comment by default; some can prepend it, e.g. Rails
`prepend_comment`. A client that appends it gets no spans. `tracestate` is not read. A
statement gets a span only when its caller sampled the trace (the traceparent's sampled flag) and the
trace id falls within the ratio, decided as OpenTelemetry's `TraceIdRatioBased` sampler decides, so
every pgcat at the same ratio keeps the same traces. pgcat starts no traces of its own: every span is
a child of a traceparent the client sent, and a statement without one isn't traced, except in a case
listed under Known gaps below.

Each simple Query and each Execute gets one `pgcat.statement` span of kind server, a child of the
caller's span. It starts when pgcat reads the statement and ends at the server's ReadyForQuery for
it: a simple Query's own, and for an Execute, the one for its batch's Sync or Flush. The Executes of
a pipelined batch all end there and share its outcome: if any of them fails, all carry the first
error. A simple Query the client sends while extended-protocol messages wait for their Sync or
Flush ends only its own span, whether a server runs it or pgcat answers or refuses it: those
messages run at their Sync or Flush, and the server's reply to it ends theirs. A span's attributes
are `db.system.name` (`postgresql`), `pgcat.pool.name`, `pgcat.pool.user`, `pgcat.server.role`,
`pgcat.shard`, `pgcat.protocol` (`simple` or `extended`), and three about the caller, as the client
was when pgcat read the statement:

- `pgcat.identity`: the client's `PGCAT_IDENTITY` state, `present`, `absent`, `expired` or
  `refused`, as the SQL observer labels it (see `sql_observer_enabled`).
- `pgcat.identity.verified`: `true` if a plugin verified the identity's token. It is `false` whenever
  the identity isn't `present`, and for any identity on a pool where nothing verifies identities,
  since pgcat then keeps the token as the client sent it.
- `pgcat.client`: the client's `application_name` if it is one of the pool's `sql_observer_clients`,
  matched exactly, else `other`. The list is empty by default, so every span says `other` and none
  carries a name the config doesn't list; it takes at most 33 values per pool and user, as the
  counts' `client` label does.

None of them comes from the identity's token, tenant or claims. A failed statement has an error
status, `error.type` and, when the server sent one, `db.response.status_code` (the SQLSTATE).

A statement pgcat answers with its own error, without a server running it, gets a span too. For
example, one that a plugin, a hook timeout, the query parser, the identity verifier or the tenant
guard refuses; one planned before a reload changed the pool's plugins; a COMMIT or ROLLBACK in a
query whose results a plugin rewrites; one in a batch that mixes statements pgcat answers itself
with ones for the server; an identity command pgcat can't run; one no server could be checked out
for (`connect_timeout`), and what waits for a Sync when that ends the session
(`checkout_failure_limit`); and the statement at which a reload ends the session, having changed the
identity's verifier or, for a client holding a server, the pool's tenant guard or server-text
withholding. Such a reload ends the session at the next message at which pgcat checks the reloaded
settings, a Query, Parse, Bind, Execute, Sync or Flush, so in the extended protocol an Execute pgcat
hasn't read by then gets no span. Nor does a statement whose pool a reload
removed before a server was checked out for it: pgcat answers it with `58000` ("No pool configured")
and ends the session. The span ends when pgcat sends the error. It has an error status,
`pgcat.refused` (`true`) and, as `error.type`, the SQLSTATE of that error (`58000` if it has none,
as the client sees it; `_OTHER` if it isn't five digits or capital letters). Nothing else from the
error is read, and the span has no `pgcat.server.role`, `pgcat.shard` or `db.response.status_code`,
since no server may have been checked out. When pgcat refuses the rest of a batch after the server
failed one of its statements, the spans keep the server's error. A pipelined batch's statements
share the refusal, as they share its outcome. A batch pgcat refuses at a Sync or Flush during COPY
IN, a simple Query's or an extended-protocol one, doesn't refuse the COPY: while the server running
it stays attached, the COPY goes on and ends at its own ReadyForQuery. In transaction mode, a Sync
pgcat answers outside a transaction during a simple Query's COPY gives the server back to the pool,
which closes it mid-COPY; inside one, pgcat fails the transaction on that server, and the session
ends. Either COPY gets no span if pgcat lets go of its server before the COPY ends, as when the
client stays idle in it past `idle_client_in_transaction_timeout`.

Statement tracing never puts the statement, its comment or parameters in spans, and its own logs
don't include them; other pgcat logging is unchanged. Other statements pgcat answers itself, such
as the identity commands it runs, have no span. Neither do those pgcat hasn't sent to a server when
it sees the client disconnect, such as Executes still waiting for their Sync. A statement a server
is already running gets a span only if pgcat receives the server's final reply before it sees the
disconnect, so a COPY waiting for the client's data gets none.

Known gaps:

- A batch the server rejects forgets the prepared statements it traced, including ones the server
  created, so their later executions have no span until they're parsed again.
- pgcat sees SQL `DEALLOCATE` and `DISCARD` only in a simple Query it successfully parses, and then
  forgets every traced statement. Run otherwise, or as a prepared statement, they leave a traced name
  in place: if SQL `PREPARE` then reuses the name, the new statement is traced under the old one's
  traceparent.
- After a reload that removes a name from `sql_observer_clients`, the client's next statement can
  still carry that name in `pgcat.client`. A client holding a server checked out before the reload
  keeps carrying it until that checkout ends, which in session mode is when the client disconnects,
  or until a reload changes the pool's plugins; the statement after either can carry it too.

Spans are exported over OTLP/HTTP (protobuf) by OpenTelemetry's batch processor: its queue is bounded
and drops spans when full, so a slow or unreachable collector costs spans, never statement latency.
Export failures are logged when they start and when they stop. The standard `OTEL_BSP_*` variables
tune the queue, `OTEL_SERVICE_NAME` and `OTEL_RESOURCE_ATTRIBUTES` the resource (`service.name`
defaults to `pgcat`). Queued spans are flushed at shutdown, for up to 5 seconds.

### trace_otlp_endpoint
```
path: general.trace_otlp_endpoint
default: <none>
```

The OTLP/HTTP traces URL statement spans are sent to, e.g. `http://otel-collector:4318/v1/traces`.
Must be `http://` with a host, a valid port if one is written, and no credentials, query or fragment.
When not set, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` or `OTEL_EXPORTER_OTLP_ENDPOINT` applies, then
`http://localhost:4318/v1/traces`; one with credentials, a query or an invalid port gets no spans.
Read when `trace_sample_ratio` first goes above 0; changing it later takes effect at restart.

pgcat sends only `Host` (from the endpoint) and `Content-Type: application/x-protobuf`; it doesn't
forward headers from `OTEL_EXPORTER_OTLP_HEADERS` or `OTEL_EXPORTER_OTLP_TRACES_HEADERS`.
Compression settings from `OTEL_EXPORTER_OTLP_COMPRESSION` / `OTEL_EXPORTER_OTLP_TRACES_COMPRESSION`
are ignored; spans are sent uncompressed.

### tcp_keepalives_idle
```
path: general.tcp_keepalives_idle
default: 5
```

Number of seconds of connection idleness to wait before sending a keepalive packet to the server.

### tcp_keepalives_count
```
path: general.tcp_keepalives_count
default: 5
```

Number of unacknowledged keepalive packets allowed before giving up and closing the connection.

### tcp_keepalives_interval
```
path: general.tcp_keepalives_interval
default: 5
```

### tcp_user_timeout
```
path: general.tcp_user_timeout
default: 10000
```
A linux-only parameters that defines the amount of time in milliseconds that transmitted data may remain unacknowledged or buffered data may remain untransmitted (due to zero window size) before TCP will forcibly disconnect


### tls_certificate
```
path: general.tls_certificate
default: <UNSET>
example: "server.cert"
```

Path to TLS Certificate file to use for TLS connections

### tls_private_key
```
path: general.tls_private_key
default: <UNSET>
example: "server.key"
```

Path to TLS private key file to use for TLS connections: a PEM `PRIVATE KEY` (PKCS#8),
`RSA PRIVATE KEY` (PKCS#1) or `EC PRIVATE KEY` (SEC1), whose label matches its contents. pgcat
won't start, or reload, with a certificate and key it can't use. Both files are read again for each
TLS connection: replace them atomically (write a new file, then rename it over the old one), then
`RELOAD` to have them checked.

### control_port
```
path: general.control_port
default: <UNSET>
example: 9931
```

The port of [the control plane](docs/control-plane.md): an HTTP API through which `pgcatctl` has
every pgcat instance run one config file, and cuts a resharded pool over on all of them. Off
unless set, and it needs `control_token`. It listens on the loopback interface, or with
`tls_certificate` set, as HTTPS on `host`. Read when pgcat starts.

### control_token
```
path: general.control_token
default: <UNSET>
```

What every request to the control plane carries. Whoever has it can replace the config file.

### control_bundle_dir
```
path: general.control_bundle_dir
default: <UNSET>
example: "/var/lib/pgcat/bundles"
```

Where the control plane keeps the `.wasm` files it is sent, each as `<sha256>.wasm`. Without it,
it takes none.

### admin_username
```
path: general.admin_username
default: "admin_user"
```

User name to access the virtual administrative database (pgbouncer or pgcat)
Connecting to that database allows running commands like `SHOW POOLS`, `SHOW DATABASES`, etc..

### admin_password
```
path: general.admin_password
default: "admin_pass"
```

Password to access the virtual administrative database

### auth_query
```
path: general.auth_query
default: <UNSET>
example: "SELECT $1"
```

Query to be sent to servers to obtain the hash used for md5 authentication. The connection will be
established using the database configured in the pool. This parameter is inherited by every pool
and can be redefined in pool configuration.

### auth_query_user
```
path: general.auth_query_user
default: <UNSET>
example: "sharding_user"
```

User to be used for connecting to servers to obtain the hash used for md5 authentication by sending the query
specified in `auth_query_user`. The connection will be established using the database configured in the pool.
This parameter is inherited by every pool and can be redefined in pool configuration.

### auth_query_password
```
path: general.auth_query_password
default: <UNSET>
example: "sharding_user"
```

Password to be used for connecting to servers to obtain the hash used for md5 authentication by sending the query
specified in `auth_query_user`. The connection will be established using the database configured in the pool.
This parameter is inherited by every pool and can be redefined in pool configuration.

### dns_cache_enabled
```
path: general.dns_cache_enabled
default: false
```
When enabled, ip resolutions for server connections specified using hostnames will be cached
and checked for changes every `dns_max_ttl` seconds. If a change in the host resolution is found
old ip connections are closed (gracefully) and new connections will start using new ip.

### dns_max_ttl
```
path: general.dns_max_ttl
default: 30
```
Specifies how often (in seconds) cached ip addresses for servers are rechecked (see `dns_cache_enabled`). Must be greater than 0.

## `pools.<pool_name>` Section

### pool_mode
```
path: pools.<pool_name>.pool_mode
default: "transaction"
```

Pool mode (see PgBouncer docs for more).
`session` one server connection per connected client
`transaction` one server connection per client transaction

### cleanup_server_connections
```
path: pools.<pool_name>.cleanup_server_connections
default: true
```

Whether pgcat resets what a client left on its server connection before another client gets it:
`DISCARD ALL` when a session pool's client leaves, otherwise `RESET` of what the client set
(`SET`, `SET ROLE`, `SET SESSION AUTHORIZATION`, `LISTEN`, prepared statements). A reset that
fails closes the connection. With `false`, nothing is reset, the session authorization and role
included: the next client may run as the role the last one set.

### load_balancing_mode
```
path: pools.<pool_name>.load_balancing_mode
default: "random"
```

Load balancing mode
`random` selects the server at random
`loc` selects the server with the least outstanding busy connections

### checkout_failure_limit
```
path: pools.<pool_name>.checkout_failure_limit
default: 0 (disabled)
```

`Maximum number of checkout failures a client is allowed before it
gets disconnected. This is needed to prevent persistent client/server
imbalance in high availability setups where multiple PgCat instances are placed
behind a single load balancer. If for any reason a client lands on a PgCat instance that has 
a large number of connected clients, it might get stuck in perpetual checkout failure loop especially
in session mode
`

The client gets a FATAL `checkout failure limit reached` with SQLSTATE `53300` before pgcat closes its connection.

### default_role
```
path: pools.<pool_name>.default_role
default: "any"
```

If the client doesn't specify, PgCat routes traffic to this role by default.
`any` round-robin between primary and replicas,
`replica` round-robin between replicas only without touching the primary,
`primary` all queries go to the primary unless otherwise specified.

### db_activity_based_routing
```
path: pools.<pool_name>.db_activity_based_routing
default: false
```

If enabled, PgCat will route queries to the primary if the queried table was recently written to.
Only relevant when `query_parser_enabled` *and* `query_parser_read_write_splitting` is enabled.

##### Considerations:
- *This feature is experimental and may not work as expected.*
- This feature only works when the same PgCat instance is used for both reads and writes to the database.
- This feature is not relevant when the primary is not part of the pool of databases used for load balancing of read queries.
- If more than one PgCat instance is used for HA purposes, this feature will not work as expected. A way to still make it work is by using sticky sessions.

### db_activity_based_ms_init_delay
```
path: pools.<pool_name>.db_activity_based_ms_init_delay
default: 100
```

The delay in milliseconds before the first activity-based routing check is performed.

### db_activity_ttl
```
path: pools.<pool_name>.db_activity_ttl
default: 900
```

The time in seconds after which a DB is considered inactive when no queries/updates are performed to it.

### table_mutation_cache_ms_ttl
```
path: pools.<pool_name>.table_mutation_cache_ms_ttl
default: 50
```

The time in milliseconds after a write to a table that all queries to that table will be routed to the primary.

### prepared_statements_cache_size
```
path: general.prepared_statements_cache_size
default: 0
```

Size of the prepared statements cache. 0 means disabled.
A `DEALLOCATE ALL` pgcat can't see, such as one run inside a function, makes one statement fail on
each server it emptied, with `prepared statement "PGCAT_n" does not exist`; pgcat then prepares the
statements there again, without retrying the one that failed.
In a sharded pool, a statement prepared in SQL (`PREPARE`, then `EXECUTE`) isn't routed by its
sharding key: pgcat refuses the `EXECUTE`, which has no key.
TODO: update documentation

### normalize_in_lists
```
path: pools.<pool_name>.normalize_in_lists
default: false
```

Send a prepared statement's `column IN ($1, $2, $3)` to the server as `column = ANY($1)` (`NOT IN` as
`<> ALL`), so the statement is one entry of the prepared statements cache however long its lists are.
Needs [`prepared_statements_cache_size`](#prepared_statements_cache_size). The client keeps its own
parameters: pgcat packs a Bind's values into the array, and answers a Describe with one type for
each value.

Only a list of this shape is rewritten: two or more parameters and nothing else, numbered in
order, each used once in the statement, declared as one type or as none. It comes after a column,
a function call or an expression in parentheses, which starts a condition (after `WHERE`, `AND`,
`OR`, `NOT`, `ON`, `HAVING`, `WHEN` or `(`). Any other is sent as it is. Three things may differ:

- The parameters may be declared as integers of several sizes (`smallint`, `integer`, `bigint`),
  as psycopg 3 does by each value's size. The array is of the widest.
- Every parameter may have the same cast to a type named in one word, written the same way:
  `id IN ($1::bigint, $2::bigint)` is sent as `id = ANY($1::bigint[])`.
- What the list is compared to may have such casts too: `lower(name)::text IN ($1, $2)`.

What a client may see differently:

- Binary values need their type: one the client declared in its Parse, or was told by a Describe of
  the statement. Without it, or with text and binary values in one list, the Bind is an error
  (`0A000`). Text values need nothing.
- A Describe says `text` for the values of a list whose type pgcat has no array type for: any but
  the common built-in ones, such as an enum. They are sent to the server as text.
- A type the client declared for a list is declared for the array, and Postgres doesn't always
  pick the same comparison for it as for `IN`: a `char(n)` column and values declared `text` are
  compared as text, so a value's trailing spaces count. Types the client leaves to the server are
  the column's, as for `IN`.
- A column of an array type can't be compared so: its statement fails (`could not find array
  type`). A cast on one of the values (`IN ($1::int[], $2)`) has the list sent as it is, and so
  does a cast to an array on all of them.
- A Describe says the widest type for every value of a list declared as integers of several
  sizes. Binary values of the smaller sizes are taken all the same.
- A statement whose lists are declared, and the same one with none declared, are two entries of
  the cache: so are lists of integers whose widest differ.
- The position in a server's error counts in the rewritten statement.
- An INSERT for several shards (see [`default_shard`](#default_shard)) can't have such a list.

Text values are packed as they are, so the client's encoding has to be one where the bytes of `"`
and `\` are only ever those characters, as in UTF8.

### two_phase_commit
```
path: pools.<pool_name>.two_phase_commit
default: false
```

The shards that write for one statement (an `INSERT` or a `COPY` that pgcat splits, an `UPDATE`
or a `DELETE` of every shard's rows, a write to a reference table), or in one transaction on
several shards, commit in two phases, so that all of them commit or none does: see
[`default_shard`](#default_shard). A write to a reference table is refused without it.
Every primary needs `max_prepared_transactions` above 0, at least the pool's connections to it.

How it goes: the last shard's transaction first writes a row of a new random id, the decision,
to the table `public.pgcat_decisions` of its database. Every other shard prepares its transaction
(`PREPARE TRANSACTION`), which keeps it ready to commit whatever happens to pgcat or to the shard.
Then the last shard commits, and that decides: the prepared transactions are committed after it.
If a shard can't prepare, or the last one can't write the decision or commit, all are rolled back,
and the client gets that shard's error.

Each shard is told to prepare along with what it writes, and the last to write the decision as
its transaction begins, so the statement takes three waits more than the writes: for the last
shard's commit, for the others to commit what they prepared, and to delete the decision. The `COMMIT` of a transaction on
several shards first asks each shard whether its transaction wrote (`txid_current_if_assigned()`),
one wait. If no more than one did, each shard just commits. If several did, the last of them
decides, and every shard the transaction reached takes part, also one that only read: five waits
more, to write the decision, to prepare, for the decision, for the others' commits and to delete
the decision.

A prepared transaction is named `pgcat_<shard>_<cluster>_<database>_<id>_<its shard>`, after its
decision: the deciding shard's number, its cluster's `system_identifier`, its database's `oid` and
the decision's id. Every 10 seconds, and when it starts, pgcat makes `public.pgcat_decisions` on
each of the pool's primaries where it isn't, looks there for prepared transactions with such names
(`pg_prepared_xacts`), and asks the pool's shards, until one is the database the decision was made
in, whatever its shard's number is now, whether the decision is there: it tries to write the decision itself, in a
transaction it rolls back. That waits for a deciding transaction that is still open (a second at
most; then it asks again later). If the decision is there, the prepared transaction is committed;
if it isn't, the deciding transaction rolled back or was lost with a crash of its shard, and can't
write it any more, so the prepared transaction is rolled back. If that database doesn't
answer, or is no shard of the pool's, the prepared transaction waits. So a prepared
transaction that a pgcat left, having stopped or lost a server, is ended by any pgcat with the
pool, and never as its decision wasn't. Unlike a transaction id, which a shard gives again when it
crashes before the transaction commits, a decision's id is never given twice.

A prepared transaction that recovery leaves as it is for two passes in a row (about 20 seconds)
is logged once at warn level, with the pool, user, shard, name and reason: its name doesn't say
where it was decided, the database its decision was made in is not a shard of the pool, a shard
that may hold its decision is unreachable or its query failed, or ending it failed. It is not
logged again while it stays, and an info line says when it is gone. The Prometheus gauge
`pgcat_two_phase_unresolved_prepared_transactions`, with the labels `pool`, `user` and `shard`,
counts such transactions on a shard. A shard has a series once a recovery pass has listed its
prepared transactions (`pg_prepared_xacts`) and tried to end each of them, including when ending
one failed. A pass that can't list them, because the shard's primary is down or the query fails,
leaves the shard's last count as it is and logs `prepared transactions not ended` instead. The
series goes away when the pool is removed, loses `two_phase_commit`, or has fewer shards.

Once every other shard has committed, pgcat deletes the decision. A decision whose transactions
recovery ended stays: recovery can't tell that every shard that took part is among the pool's now.
Rows left in `public.pgcat_decisions` can be deleted by hand once no shard has a prepared
transaction whose name starts with `pgcat_`, shards since removed from the pool included.

What to know:

- Until its prepared transaction is ended, a shard's rows aren't there, and the rows it wrote stay
  locked. A client that was told of the commit can find some shards' rows missing for that long.
- pgcat only ends the prepared transactions of the pool's user, in the pool's databases, and only
  while `two_phase_commit` is on. Before turning it off, or changing which cluster a shard number
  is, see that `pg_prepared_xacts` has none left whose name starts with `pgcat_`: one that is left
  has to be ended by hand (`COMMIT PREPARED`, `ROLLBACK PREPARED`).
- A prepared transaction whose name starts with `pgcat_` but isn't in the form above is left
  alone, and pgcat logs that it has to be ended by hand, as it can't tell how it was decided.
- The pool's user has to be able to write `public.pgcat_decisions` on every primary. pgcat makes
  it (`CREATE TABLE public.pgcat_decisions (id uuid PRIMARY KEY, pool text NOT NULL)`) where it
  isn't, also in the deciding transaction itself, if the user may create tables in `public`;
  otherwise make it so, with `SELECT`, `INSERT` and `DELETE` granted to the user. Until it's
  there, a commit on several shards fails with the deciding shard's error, and none commits. The
  table is no table of the pool's: pgcat doesn't take it for a reference table, and refuses a
  client's statement that names it, on whatever shard it would run (after `SET SHARD` too), also
  a `DROP` or `TRUNCATE` of it, and one that reaches every table of a role or of the schema
  `public`: `DROP OWNED`, `REASSIGN OWNED`, `GRANT` or `REVOKE` `ON ALL TABLES IN SCHEMA public`,
  and a `DROP` or rename of the schema `public`. A pool of one shard without `two_phase_commit`
  makes no decisions and has none of them to lose: it refuses none of these, unless its shard had
  the table when pgcat started or last reloaded (a two-phase pool on the same database, or this
  one before the setting was turned off). That is a guard against mistakes, not a permission: a function
  that names it in its body, or `query_to_xml`, can still reach it.
- Once the decision is made, a cancel the client sends doesn't stop the other shards' `COMMIT
  PREPARED` (or `ROLLBACK PREPARED`): pgcat runs it again.
- A transaction that wrote on several shards and was then made read only
  (`SET transaction_read_only = on`) can't write its decision, so it fails and none commits.
- A transaction that can't be prepared fails: one that used a temporary table, for one.
- The last shard has to keep what it committed: with `synchronous_commit` off, or after a failover
  to a replica that was behind, the other shards may have rows that it lost. Such a loss is outside
  what two-phase commit keeps.

### sync_application_name
```
path: pools.<pool_name>.sync_application_name
default: true
```

Whether pgcat sends the client's `application_name` to the server. By default, when a client
takes a server connection whose `application_name` differs from the client's, pgcat runs
`SET application_name` on it first, so the server sees each client's name.

When false, server connections keep the name pgcat connects with, `pgcat`, which is what the
server reports in `pg_stat_activity` and to `SHOW application_name`. Clients with different
names then share server connections without that extra round trip at checkout. If a client
changes the name on the server (`SET application_name`, `set_config()`), pgcat sets `pgcat` back
the next time the connection is checked out, so in transaction mode the change lasts until the
end of the client's transaction. The name the client connected with is still what pgcat uses
for `SHOW CLIENTS` and logs; `SHOW SERVERS` shows the client's current name, which follows the
client's own `SET application_name`. The other tracked parameters (`TimeZone`,
`client_encoding`, ...) are synced either way.

A reload that changes the setting recreates the pool, as for other pool settings. Each client
switches to the new pool when it next takes a server connection; a session-mode client keeps
the server connection it holds until it disconnects.

### query_parser_enabled
```
path: pools.<pool_name>.query_parser_enabled
default: true
```

If Query Parser is enabled, we'll attempt to parse
every incoming query to determine if it's a read or a write.
If it's a read query, we'll direct it to a replica. Otherwise, if it's a write,
we'll direct it to the primary.

Queries that differ only in their values (`WHERE id = 1`, `WHERE id = 2`) have one shape, and each
pool remembers where its last 10,000 shapes went, so only the first query of a shape is parsed in
full. That holds while routing is all that reads the statements: not with plugins, the SQL
observer, tracing, `db_activity_based_routing` or `automatic_sharding_key`. A shape is a 64-bit
hash: two shapes with the same hash would be routed alike.

### plugins_require_parse
```
path: pools.<pool_name>.plugins_require_parse
default: false
```

If plugins are configured and this setting is enabled, queries the query parser can't handle
(syntax Postgres 17 doesn't have, longer than `query_parser_max_length`, or nested too deep) that
might touch a table
a plugin checks are rejected with an error instead of being forwarded to the server without the
plugins seeing them. A query might touch such a table if its text names one (in any case), or has
Unicode escapes (`U&"..."`), which can spell any name. While any table is checked, so might a
`VACUUM`, which can process every table, a `DO` block, `CREATE FUNCTION` or `CREATE PROCEDURE`,
whose body is a string that can name any table, or, if its text has one of those words, a query
that pgcat can't split into tokens. Other queries the parser can't handle are forwarded, for the
server to answer.
A `DO` block always counts as something the parser can't handle: its body is a string.
A query is nested too deep at about 45 operators, joins or calls inside one another (`a + b + ...`
with 46 terms is one), at about 90 queries in a `UNION`, or with more than 256 `+` or `-` signs in
a row, even in a string (dashes from a `--` on don't count).

With this setting, or while any process-wide plugin is registered (which makes pgcat require
parsing on every pool), while table access lists any table, it also refuses a `CREATE FUNCTION` or
`CREATE PROCEDURE` the parser reads whose body is a string, so no string body reaches the server.
Without either, table access checks names only: those queries are forwarded, and so is a
string-bodied function the parser reads. pgcat warns about such a pool when it loads the config.
Table access matches a table's name without its schema, folded to lower case unless it's quoted, so
it refuses a listed name with a `.` and warns about one with upper case letters.

A plugin configured in a pool's `[plugins.<name>]` section refuses, while it's on, every query the
parser can't handle on that pool, with or without this setting, unless it declares that it checks
only some tables (see docs/plugin-registration.md). `RESET` is still forwarded.

Statements pgcat refuses, here or in a plugin, fail like statements the server refuses: with an
ERROR (the connection stays usable) and a SQLSTATE, `0A000` for queries pgcat can't parse, `42501`
for statements a plugin denies and `XX000` for a plugin that failed, unless the plugin gives its own.
A refused statement inside a transaction fails the transaction, so the rest of it can't commit: the
client can only roll it back.

### plugin_hook_timeout
```
path: pools.<pool_name>.plugin_hook_timeout
default: 5000 # milliseconds
```

Longest a plugin may take on one statement, waiting for a free hook slot (see
`plugin_hook_concurrency`) included. A plugin that takes longer fails the statement with `PH001`
(`PH002` if it never got a slot), instead of holding the client's connection. The same bound
applies to a configured plugin verifying a `SET PGCAT_IDENTITY` token: the `SET` fails with
`PH001` or `PH002`, and the previous identity is cleared. Must be greater than 0.

### identity_required_for_plugins
```
path: pools.<pool_name>.identity_required_for_plugins
default: false
```

If enabled, plugins that support it reject the statements they cover when the client hasn't
attached a caller identity to its connection. Each plugin decides which statements it covers; the
built-in `table_access`, `intercept`, `query_logger` and `prewarmer` plugins ignore this setting.
A configured plugin (see `pools.<pool_name>.plugins.<name>` Sections) can require it on the pools
it's enabled on. Clients attach an identity with commands answered by pgcat itself, over the simple
or extended protocol:

```sql
SET PGCAT_IDENTITY TO '<token>';  -- or SET PGCAT_IDENTITY = '<token>'
SHOW PGCAT_IDENTITY;              -- whether it's set, and a fingerprint (never the token)
RESET PGCAT_IDENTITY;
```

What the identity is attached to, and for how long:

- **The client connection.** pgcat keeps the token on the client connection, not on a server
  connection, so it survives transaction pooling: an autocommit statement carries it without a
  `BEGIN`, and so does every statement after it.
- **Until the client replaces or clears it.** It's held until the next `SET PGCAT_IDENTITY`,
  `RESET PGCAT_IDENTITY`, `DISCARD ALL` or `RESET ALL`, or until the client disconnects.
  `COMMIT` and `ROLLBACK` don't touch it, including the `ROLLBACK` of a transaction it was set
  in. A plugin that verifies tokens (see below) can refuse one: the `SET` then fails and the
  previous identity is cleared too. An identity whose verified token expires is forgotten.
- **Never sent to Postgres.** The commands are answered by pgcat, and take effect when pgcat
  answers them: one in a batch pgcat refuses (one that also has statements for the server)
  changes nothing. Queries that mix an identity command with other SQL, or use another form of
  it (`SET LOCAL PGCAT_IDENTITY`), are rejected so the token can't reach the server, its logs or
  `pg_stat_statements`. So are `SET`, `RESET` and `SHOW` of a setting named with Unicode escapes
  (`SET U&"..."`), which pgcat doesn't decode, and `set_config()` calls whose name is
  `pgcat_identity` (in any case, also as `pg_catalog.set_config` or in a `DO` block), or isn't a
  string literal in a query that mentions `pgcat_identity` or has Unicode escapes. These are all
  refused with `0A000`. Other SQL goes to Postgres as it is, with any token a client puts in a
  literal, or in a `set_config()` whose name pgcat can't read (an expression that doesn't spell
  it, a bound parameter or, on a pool without `identity_tenant_parameter`, a name with backslash
  escapes after the client turns `standard_conforming_strings` off). pgcat logs a fingerprint
  instead of the token. Fingerprints are keyed per pgcat process: the same token has a different
  one on another pgcat instance or after a restart, so they only correlate log lines of one
  process.

### identity_tenant_parameter
```
path: pools.<pool_name>.identity_tenant_parameter
default: <none>
example: "app.tenant"
```

A custom session parameter that carries the tenant of the client's identity to Postgres, so that
row-level security can use it in autocommit statements and transactions alike:

```sql
CREATE POLICY tenant_rows ON accounts
  USING (tenant_id::text = NULLIF(current_setting('app.tenant', true), ''));
```

The tenant comes from a plugin that verifies the token of `SET PGCAT_IDENTITY`, one in a
`plugins.<name>` section (below). A pool has one such plugin at most; with none there is no
tenant. A pool with one must set this parameter: pgcat refuses to start otherwise. pgcat treats
the parameter like the startup parameters it tracks: when a client checks out a server
connection, and before each of its statements is sent, pgcat sets the parameter to the client's
tenant, or resets it if the client has none. A server connection
therefore carries a client's tenant only while that client is using it: the next client sets its
own tenant or resets it before its first statement. Read the parameter with `missing_ok`
(`current_setting(name, true)`): it's NULL on a connection pgcat never set it on and `''` after
a reset.

The tenant can also pick the client's shard: see `shard_by_tenant`.

Postgres doesn't report custom parameters back, so pgcat tracks what it set on each server
connection. It sets the parameter at every checkout, since the last client's statements may have
changed it without naming it (a function, view, rule or default that sets it). Within a checkout
it sets it again when it can't be sure: after a transaction in which it set it ends (a `ROLLBACK` undoes a `SET`) or rolls back to a savepoint,
and after the client or pgcat's cleanup runs `DISCARD ALL` or `RESET ALL`. It also sets it again
after any statement that could name it (one that mentions both parts of its name, `set_config`,
`EXECUTE` or a Unicode escape) and wasn't rejected, in case it changed the parameter anyway.

One case is left: when pgcat sets the parameter inside a transaction (the client changed its
identity in it, or pgcat had to set it again), and the client sends `ROLLBACK` and more statements
in one simple query, those statements run with the value from before the transaction. That value
is the same client's earlier tenant, never another client's: the server connection stays with the
client for the whole transaction.

Clients can't set the parameter themselves: queries that `SET` or `RESET` it (also in
`ALTER ... SET` or a function's `SET` clause), or call `set_config()` with its name or with a name
that isn't a string literal, are rejected (`42501`). So are queries pgcat can't read as Postgres
would: ones with Unicode escapes (`U&'...'`, `U&"..."`), which can spell the parameter or
`set_config` without writing either, and every `DO` block and `CREATE FUNCTION` or
`CREATE PROCEDURE`, whose bodies are SQL with their own quoting and escapes inside a string.
pgcat can't see what existing database objects do, so the database has to keep the client from
changing the parameter through them (see below).

pgcat finds these statements by reading queries the way Postgres splits them into strings and
comments, which depends on `standard_conforming_strings` and `client_encoding`. In a pool with
this setting, clients can't change either (`SET client_encoding` or `SET NAMES` to UTF8 is
allowed), and a client whose session would have `standard_conforming_strings` off or a client
encoding other than UTF8, from its startup parameters or the database's defaults, is refused at
connection with `0A000`. If the server reports either later (a function changed it), the client
is disconnected with the same error and the server connection is closed.

Row-level security only holds if the database also keeps the pool's role under it:

- The role doesn't own the tables (owners bypass their policies unless the table has
  `FORCE ROW LEVEL SECURITY`), and isn't a superuser or `BYPASSRLS`.
- The role can't `SET ROLE` or `SET SESSION AUTHORIZATION` to a role that is any of those: it
  isn't a member of one.
- The role can't execute any function or procedure that sets the tenant parameter (revoke
  `EXECUTE` on such functions from `PUBLIC`), and no view, rule, trigger or column default it can
  reach calls one. Not creating or owning one isn't enough: calling one is.
- The role can't create such objects: it has no `CREATE` on any schema, and no `TEMPORARY` on the
  database (`REVOKE TEMPORARY ON DATABASE ... FROM PUBLIC`), which also stops temporary views,
  rules and column defaults, and temporary tables. Revoking `USAGE ON LANGUAGE plpgsql` from
  `PUBLIC` also stops `DO` blocks at the database.
- The database and role defaults keep `standard_conforming_strings` on, and the database encoding
  lets clients use UTF8.

If a function that sets the parameter is reachable anyway, pgcat can't stop a statement from
calling it and reading under the changed value in the same statement (`SELECT set_tenant('x'),
(SELECT ... FROM docs)`), nor the same client's later statements in that checkout from running
under it. The next checkout sets the client's tenant again.

### shard_by_tenant
```
path: pools.<pool_name>.shard_by_tenant
default: false
```

Send a client's queries to the shard of the tenant of its identity (`SET PGCAT_IDENTITY`, verified
by a plugin). Turn it on only if tenants are the pool's sharding keys: the tenant is read as a key
of `sharding_key_type` and hashed with `sharding_function`. While the client's identity names such
a tenant, pgcat doesn't look for a sharding key in its queries, and `SET SHARD`,
`SET SHARDING KEY` and sharding comments don't move it. A tenant that isn't a key of that type
(`acme` where keys are numbers) picks no shard.

A client can't change shards while it holds a server: inside a transaction, or in session mode
after its first query. If it sets an identity whose tenant is on another shard then, its next
statement fails and its connection is closed. So set the identity between transactions, or in
session mode before the first query.

### plugin_response_batch_rows
```
path: pools.<pool_name>.plugin_response_batch_rows
default: 500
```

Plugins that rewrite result rows receive them in batches of up to this many rows.

### plugin_response_batch_bytes
```
path: pools.<pool_name>.plugin_response_batch_bytes
default: 1048576 # 1 MB
```

Plugins that rewrite result rows receive them in batches of up to this many bytes,
or `plugin_response_batch_rows` rows, whichever comes first.

### sql_observer_enabled
```
path: pools.<pool_name>.sql_observer_enabled
default: false
```

If enabled, pgcat counts the SQL statements clients send for execution through the pool and
exports the counts with the Prometheus metrics. A statement is counted once, when pgcat admits
it, as the client wrote it: before plugins rewrite or refuse it, and whether or not the server
then runs it. Commands pgcat answers itself (`PGCAT_IDENTITY`, its custom commands) and the SQL
pgcat sends on its own are not counted.

Simple queries the query parser parsed are counted, and so is the first Execute of each portal
whose statement the parser parsed (once per Bind, as the client Parsed it; fetching more rows
with further Executes counts nothing). The count is a lower bound, except after pgcat refuses a
rebind of a portal, which can count that portal's next Execute again (it then fails at the
server, as the refusal fails the transaction). What pgcat could not count is
reported as gap events: each one is a message whose statements went uncounted, not a number of
statements. To count Executes pgcat keeps a small, fixed-size record per client (at most 128
statements and 128 portals, names up to 128 bytes, kept as keyed hashes rather than copies, at
most 16,512 bytes in all), allocated only for clients of pools that observe. The relation
classifier's 16 KiB scratch is one per worker thread, not per client. When the record overflows
or is invalidated, it is dropped, never grown, and the Executes it can't account for are gap
events.

With the prepared statement cache on (a transaction-mode pool with a nonzero
[`prepared_statements_cache_size`](#prepared_statements_cache_size)), a named statement isn't kept
in this record. Its classification is kept once on the pool's cached statement, set by the first
client whose Parse of that SQL text the parser parsed and no plugin rewrote, so it depends only on
the SQL text and the pool's parser and observer config, and pgcat finds it through the client's own
prepared statements, so the 128-statement bound doesn't apply to it: it is counted for as long as
the client's prepared statement makes it run. Each cached statement pgcat holds is 48 bytes larger
for this, with the observer off too. Where the cached statement's classification isn't this client's
(the unnamed statement, statements a plugin rewrote, and statements this client classified
differently), the client's own is kept with the client's prepared statement, so it goes, and is put
back, with it; each hash bucket of a client's prepared statements is 16 bytes larger for this, also
with the observer off, and with the observer on each statement with its own classification takes one
44-byte allocation, made with its Parse. The record still keeps the statements pgcat answers itself,
as well as all portals; with the cache on, these tables start empty and grow as they are used, up to
the same 128 entries each, so a client binding more than 128 distinct portals still overflows. With
the cache off, the record and its bounds are as described above.

What a batch of extended protocol messages stages in the record stands once staged: pgcat doesn't
take it back when it refuses the batch or the server answers it with an error, and counts already
made stay. A name the batch defined counts when it is executed, though the server may not have
created it. A name the batch redefined counts as the new definition until it is defined again, so
with the prepared statement cache off, after pgcat refuses a batch that redefines a statement, or
the server fails it before the redefinition, the server keeps running the old definition while its
Executes are counted as the new one. With the cache on, a statement is counted as what the client's
prepared statement runs: pgcat puts back the client's prepared statements when it refuses a batch,
except a batch for every shard refused only for its Binds and Executes, whose Parses and Closes
stand as Postgres would have run them, and the count follows, and a batch the server fails was sent,
so what it prepared stands in pgcat and in the counts. A name the batch closed is forgotten, so its
later Executes are gap events; with the cache on, a statement is forgotten only when pgcat drops it
from the client's prepared statements. This only changes the counts, never what pgcat or the server
runs.

- `pgcat_sql_observer_observing{pool,user}`: 1 if the pool counts, 0 if not. A pool that isn't
  counting exports no counts, so it can't be mistaken for one without traffic. This reflects the
  pool's current config, but each client reads the setting from its own copy of the pool's
  settings, refreshed when it next takes a server from the pool, so a reload is not an instant
  switch for every client: one still holding the older settings (such as a session-mode client,
  or one whose statements pgcat answers itself) can keep counting after the pool stops observing,
  or not count yet after it starts. The counts are cumulative, so what such a client counted while
  the pool didn't export it shows once the pool observes again.
- `pgcat_sql_observer_attempts_total{pool,user,client,identity}`: statements counted, by the
  client's `application_name` (`client`, see below) and its `PGCAT_IDENTITY` state when the
  statement was admitted (see below).
- `pgcat_sql_observer_gap_events_total{pool,user,client,reason}`: messages not counted, by the
  client's `application_name` (`client`) and by reason:
  `unparsed_query` (a simple query the parser didn't parse, or with the parser disabled),
  `refused_unparsed` (a simple query refused before it was parsed), `unparsed_statement` (an Execute
  of a prepared statement the parser didn't parse, or of one dropped from the record before the
  server was last idle: pgcat forgets why a statement is missing when a transaction ends, so read
  this reason as statement metadata unavailable, not only as parser coverage), `unknown_portal` (an
  Execute of a portal pgcat has no record of, such as a SQL cursor's) and `metadata_invalidated` (an
  Execute whose statement was dropped from the record: a statement that ended the portal, a
  Close, the server being taken from the client, or the record's bounds).

- `pgcat_sql_observer_relation_attempts_total{pool,user,relation,identity}`: for each counted
  statement, the tables it names, from the statement as the client wrote it (before plugins
  rewrite it). `relation` is the bare table name, without its schema (the database is the `pool`
  label), or one of three fixed labels: `other` (a new name once the pool's names are full, see
  below), `unknown` (anything pgcat can't attribute: a function or other non-table source, a name
  with three parts, an unquoted non-ASCII name, unsupported syntax, more than 16 distinct
  relations, or a statement prepared before the pool was removed and added back) and
  `no_explicit_relation` (a statement naming no relation, such as `SELECT 1` or
  `BEGIN`). A statement naming several relations counts once in each, and once per relation
  however often it repeats one, so these are not statement counts: the series do not sum to
  `attempts_total`. Names fold as PostgreSQL folds them: unquoted names to lower case, `"quoted"`
  names exactly. A name PostgreSQL would accept unquoted (lower-case ASCII letters, digits, `_`
  and `$`, not starting with a digit) is its own label, so `Public.Orders` and `"public"."orders"`
  are both `orders`; any other name keeps its quotes, with embedded quotes doubled (`"Orders"`,
  `"order items"`), as does a table named like a fixed label (`"other"`). A name is cut to 63
  bytes on a character boundary, as PostgreSQL cuts identifiers, so names PostgreSQL reads as one
  share a label; the label is then cut to 64 characters, quotes included, and names sharing a
  label share its series. A quoted name of 63 one-byte characters loses only its closing quote,
  but embedded quotes are doubled, so a name loses real content once its characters plus its
  embedded quotes exceed 63: one embedded quote in a 63-character name is enough. Two names
  PostgreSQL keeps apart that differ only past that cut share a label (a deliberate false
  positive). Dropping the schema and
  never consulting the search path means a temp table, or the same name in two schemas, counts
  under one label (a deliberate false positive). CTE names, aliases and function names are never
  labels. A view is labeled by its own name, not the tables under it. Overflowing the relation
  bounds changes only these series, never `attempts_total` or the gap events.

Every table name the parser sees is recorded, in the order first seen, up to 1,000 names per pool
and user. These counters are shared by that pool's clients and are not part of the per-client
record above. A name keeps its series while the pool exists: names are never evicted, and a config
reload that keeps the pool keeps them all (and their counts). Removing the pool from the config
and adding it back starts an empty set. The counters are allocated 64 names at a time as names
are first seen, so a pool that never counts a name allocates none. When a pool first reaches 800
names, and again when it reaches 1,000, pgcat logs one warning with the pool, user and count. Past
1,000, new names count as `other`, and pgcat logs a warning naming up to 16 of the names seen
since the previous such warning, at the next overflow at least a minute later (per pool and user);
a name seen under contention, or after the last overflow, may go unlisted. The counts are exact
either way. A name takes its place when pgcat first classifies a statement naming it, which is at
Parse for a prepared statement, so a statement that is only prepared, or is refused after it was
parsed, still takes one, though it counts nothing.
The relation series take up to 1,003 × 4 series per pool and user. Datadog folds metric tag
values to lower-case names of at most 200 characters, other characters becoming `_`, so a quoted
or mixed-case label may be merged with another there.

The attempt and gap counters label the client's `application_name` (as pgcat tracks it for the
client: the startup parameter, or a later `SET application_name` once the server reports it) as
`client`: its own name if it is one of the pool's `sql_observer_clients`, else `other`. A name
matches only exactly (case and all); every other name, the empty one included, counts as `other`,
so by default every client counts as `other`. `client` takes at most 33 values per pool and user
whatever clients send, and the counters are a fixed 2,376 bytes per pool and user (33 × 9
counters, plus the names, allocated whether or not the pool observes), shared by its clients,
with nothing added per client. A pool exports `other` from the
start and a configured client once it has counted a statement or a gap event (in both metrics),
so an unused client exports no series; the attempt and gap series take at most 33 × 9 per pool
and user. The label is never read from `PGCAT_IDENTITY` or its token, and it only labels the
counts.

Both counted metrics label the client's `PGCAT_IDENTITY` state as `identity`:

- `present`: a verified, unexpired identity is set.
- `absent`: none was ever set, or it was reset (`RESET PGCAT_IDENTITY`, `DISCARD ALL` or
  `RESET ALL`).
- `expired`: the identity set expired. It stays `expired` until the next successful `SET` or a reset.
- `refused`: the last `SET PGCAT_IDENTITY` was refused. It stays `refused` until the next successful
  `SET` or a reset.

The state only labels the counts: authorization and plugins see the client as having no identity
whenever it isn't `present`. The first time a relation is counted for a pool and user with an
identity other than `present`, pgcat logs one info line on the `pgcat::sql_observer::callers` log
target with the pool, user, relation, identity state, `application_name` (cut as below) and client address
(at most once per relation and state, so at most 3,000 lines per pool and user); the relation and
`application_name` are in double quotes. In this line and the overflow warning, client-chosen text
(table names, `application_name`) is escaped: `\`, `"`, control characters (such as a newline,
`\n`, or an escape, `\u{1b}`) and Unicode line and bidi controls.

Statements counted with an identity other than `present` are also sampled on the
`pgcat::sql_observer::unidentified` log target: one info line per such statement, with the pool,
user, identity state, the `application_name` (cut to 64 bytes on a character boundary, then
escaped as above, so a long name can't grow the line), the client's address (to
find a client whose name is missing or generic) and the first relation the statement
names that has a label (else its fixed label: `other`, `unknown` or `no_explicit_relation`), at
most 10 lines per minute per pool and user. Statements past the budget aren't logged; the next
line says how many went unlogged since the line before it (a statement counted while another
thread holds the budget may go uncounted there too). The line never carries the SQL text or the
`PGCAT_IDENTITY` token.

The global attempt and gap counters survive a config reload for as long as the pool exists, and
so do the relation series. A query admitted just before a reload enables the parser is recorded
once, as the gap it was admitted as; its statements are not counted as well.

### sql_observer_clients
```
path: pools.<pool_name>.sql_observer_clients
default: []
```

The `application_name`s the SQL observer counts under their own `client` label (see
`sql_observer_enabled`); every other client counts as `other`. Statement spans take their
`pgcat.client` from the same list, whether or not the pool observes (see `trace_sample_ratio`).
At most 32 names, each 1 to 64 bytes, distinct, without control characters or commas, and not
`other`. A name keeps its counters across reloads for as long as the pool exists, even after it is
removed from the list, so the counts stay monotonic; a pool takes at most 32 names over its
lifetime, and a name added past that counts as `other`, with a warning.

### primary_reads_enabled
```
path: pools.<pool_name>.primary_reads_enabled
default: true
```

If the query parser is enabled and this setting is enabled, the primary will be part of the pool of databases used for
load balancing of read queries. Otherwise, the primary will only be used for write
queries. The primary can always be explicitly selected with our custom protocol.

### sharding_key_regex
```
path: pools.<pool_name>.sharding_key_regex
default: <UNSET>
example: '/\* sharding_key: (\d+) \*/'
```

Allow sharding commands to be passed as statement comments instead of
separate commands. If these are unset this functionality is disabled.

### default_shard
```
path: pools.<pool_name>.default_shard
default: "shard_0"
```

Where a query goes when nothing chose its shard.

- `shard_<number>`: that shard, e.g. `shard_0`
- `random`: a shard at random
- `random_healthy`: a shard at random, favoring the shards with the fewest recent errors
- `all`: every shard, for a statement that names a sharded table; a random shard, for one that
  names none

A function call (the fast-path protocol libpq's large-object functions use) goes where a query
with no sharding key would: the shard the client chose, or the last sharding key's, or a
`shard_<number>` default. With none of them, on a pool of several shards, it's refused. It runs on
the primary unless the client chose a role (`SET SERVER ROLE`).

`all` needs `automatic_sharding_key`, `query_parser_read_write_splitting` and
`prepared_statements_cache_size`, without `db_activity_based_routing`. A statement with a sharding
key still goes to that key's shard, and so does every statement of a client that chose its shard
(`SET SHARD TO`, `SET SHARDING KEY TO`, a shard in a comment). One without a key has to come alone
(in transaction mode, with no plugin hooks, outside a transaction or in one that pgcat keeps: see
[Transactions on several shards](#transactions-on-several-shards)), and gets one reply:

- A `SELECT` whose rows only have to be put together runs on every shard. pgcat appends their
  rows, up to its `LIMIT`, or adds up their `count`, `sum`, `min`, `max` and `avg` of numbers.
  Every shard is asked, even when the first ones have the `LIMIT`'s rows. Sharded tables can be
  joined if the join says their sharding keys are equal (`o.customer_id = i.customer_id`): such
  rows are on one shard. A positive `IN` subquery on the sharding key (`outer.key IN (SELECT
  inner.key ...)`) or an `EXISTS` / `NOT EXISTS` subquery correlated on qualified sharding keys
  (`inner.key = outer.key`) over plain tables runs on each shard the same way (`NOT IN` runs in
  DataFusion because of SQL `NULL` semantics). A `GROUP BY`, `DISTINCT` or `DISTINCT ON` that
  includes the sharding key (without window functions or `ROLLUP`/`CUBE`/`GROUPING SETS`) also runs
  whole on each shard, including `HAVING`, `avg`, `count(DISTINCT ...)` and `ORDER BY` expressions.
  A `DISTINCT` of groups has to include the key too, not just the `GROUP BY`. A bare name in
  `DISTINCT ON` is an output column's first, as in `ORDER BY`: `DISTINCT ON (customer_id)` of
  `region AS customer_id` is of regions, and isn't run whole. `INTERSECT ALL` and `EXCEPT ALL`
  across shards are refused (`0A000`): their rows can't be merged.
  A table without the sharding key's column is whole on every shard, and joins with anything.
- A `SELECT` like that with an `ORDER BY` or a `GROUP BY` is sorted, or grouped, by every shard,
  and pgcat merges their rows as they come: it holds no more of them than it has read and not
  yet sent. It sorts by columns and by expressions of them (arithmetic, casts, `CASE`; no volatile
  function), groups by columns, with `count`, `sum`, `min`, `max` and `avg`, merges a plain
  `DISTINCT` (each shard sends its distinct rows, and pgcat drops the repeats) and a `DISTINCT ON`, and takes a `LIMIT` and an `OFFSET` (a parameter of either has to be an integer: as text, or in binary as an `int2`, `int4` or `int8`; else error `0A000`). For an `avg`,
  each shard sends the sum and the count of its values, and pgcat divides: the result is Postgres's,
  a `numeric` of integers and of numerics, with its scale, and a `double precision` of floats (each shard adds up a `real` as a `double precision`, as Postgres does, but in another order, so the last digit may differ). A merged `sum` or `avg` of numerics is exact to 38 digits, counted with the decimals; past that it fails with error `22003`.
  With a `GROUP BY`, a `count(DISTINCT x)` of a column (one x, which may have a `FILTER`) merges too:
  each shard groups by x as well, and pgcat counts each x of a group once (text by its bytes). Then
  a `sum` of a `real` next to it adds up more parts, so its last digit may differ. Without a
  `GROUP BY`, a `count(DISTINCT ...)` takes DataFusion.
  pgcat applies a `HAVING` to the merged groups: comparisons (`=`, `<>`, `<`, `<=`, `>`, `>=`)
  of an aggregate or a group's number with a number or a parameter, and `IS [NOT] NULL` of an aggregate or a group's value,
  joined by `AND`, `OR` and `NOT` (a group is kept only if it is true, not if it is NULL). With an
  `ORDER BY` of an aggregate, pgcat holds the groups, sorts them, and then takes the `OFFSET` and
  the `LIMIT`: with a `LIMIT`, only the groups the client may get, and up to `scatter_memory_limit`
  of them in all. A statement that needs more fails (error `54000`). With either, each shard sends all its
  groups. Text is put in order, and a `min` or `max` of it picked, byte by byte (`COLLATE "C"` or `COLLATE "POSIX"`, which may be written
  explicitly), not by the database's collation, also for a column declared with another collation, and the client's encoding has to be UTF8; any other
  explicit `COLLATE` (such as `COLLATE "default"` or a locale collation) is refused with error
  `0A000`. Where pgcat isn't sure which column a name means, the statement runs the next way.
- Any other `SELECT` (a join on other columns, another `HAVING`, a `count(DISTINCT ...)` without
  a `GROUP BY`, an aggregate of an expression (`avg(total + 1)`), a window function, a subquery that isn't on the sharding key) takes a pgcat built
  with the
  `datafusion` cargo feature: `cargo build --release --features datafusion`. pgcat asks the
  shards for the rows the statement reads, and runs it on them itself, in up to
  `scatter_memory_limit` of memory. The client's encoding has to be UTF8. Without the feature,
  the statement is refused.
  With it, these are refused with error `0A000`, as pgcat can't answer them as Postgres would: a
  table whose name is sharded in one schema and not in another, unless the statement names its
  schema; a `SELECT *` over a `RIGHT` or `FULL JOIN ... USING` (list the columns instead); a
  `NATURAL RIGHT JOIN` or `NATURAL FULL JOIN` (join with `USING` instead); a `RIGHT` or `FULL JOIN`
  with `USING` or `NATURAL` that pgcat cannot rewrite, such as one in parentheses, in a set
  operation of more than two queries or in a subquery of an expression (join with `ON` instead);
  an inner or `LEFT JOIN` after a `RIGHT` or `FULL JOIN ... USING` in the same `FROM` item that
  is `NATURAL` or joins `USING` a column the earlier join merged (join with `ON` instead); and a
  uuid not written in lower case with hyphens compared with an expression of a uuid column other
  than the column itself or the column cast to text, such as `COALESCE(u, v)`. A text literal or
  parameter compared with a uuid column that isn't a uuid fails with error `22P02`, as in
  Postgres. Inside a subquery, a reference to the merged column of a `RIGHT` or
  `FULL JOIN ... USING` has to be qualified with a table name (for a `FULL JOIN`, write
  `COALESCE(a.x, b.x)`): an unqualified one (that isn't a column of the subquery's own tables) is
  an error.
  With more statements running than [`scatter_query_concurrency`](#scatter_query_concurrency)
  allows, one fails with `53000`.
- An `INSERT ... VALUES` with a column list and a sharding key in every row is split: each shard
  inserts its rows.
- A `COPY ... FROM STDIN` in the text or the CSV format, with a column list that has the sharding
  key, is split too, row by row as the data comes. It's a simple query, of a client whose encoding
  is UTF8, with no option but `FORMAT`, `DELIMITER`, `QUOTE`, `ESCAPE` and `HEADER`, and its data
  doesn't end in `\.`.
- An `UPDATE` or a `DELETE` of one sharded table runs on every shard, each on its own rows. The
  reply says how many rows they wrote together, with the rows of a `RETURNING`. Other sharded
  tables it reads have to be joined to it on the sharding key. It can't set the sharding key:
  the row would be on the wrong shard.
- A write to a table that every shard holds all of (one without the sharding key's column: a
  reference table) runs on every shard, so their copies stay the same: `INSERT`, `UPDATE`,
  `DELETE`, `MERGE`, `TRUNCATE` and `COPY ... FROM STDIN`. It needs
  [`two_phase_commit`](#two_phase_commit). See [Reference tables](#reference-tables).
- Any other statement is refused with error `0A000`.

A prepared statement (the extended protocol) runs on every shard like a simple query, with its
parameters, in the text or the binary format. It has to be bound once and executed once, in a
batch of its own that ends with that Execute and Sync, as drivers send it: a Describe of the
statement comes in a batch before. One that pgcat merges or runs itself can't have its `IN` lists
sent as arrays (`normalize_in_lists`).

The shards of a `SELECT` are all sent it before any reply is read, so they work at once, and it
takes as long as its slowest shard. The shards of an `INSERT`, an `UPDATE` or a `DELETE` write
one after another, in the order of the shards: so two statements never wait for each other's
rows on different shards, which no shard could see or end. The rows of a `COPY` go to their
shards as they come, so a `COPY` can wait so, for another or for a statement that writes the
same keys: give the shards a `lock_timeout` if that can happen.

Outside a transaction, the shards of a statement that writes each write in a transaction, and
commit one after another once all have written. If a commit fails after another went through,
the client gets error `XX000`, which says how many shards committed. With
[`two_phase_commit`](#two_phase_commit), all of them commit or none does.

pgcat knows which tables are sharded from what it read at startup or at the last reload (see
[`automatic_sharding_key`](#automatic_sharding_key)): it finishes reading them at startup before
serving clients, and if that read fails, statements on a `default_shard = "all"` pool are refused
with error `0A000` until a reload loads the schema. A table made since counts as not sharded
until then, and a foreign table always does. A view or materialized view that depends on a sharded
table (directly or through other views) is refused with error `0A000`; a view over only reference
tables still runs on one shard.

#### Reference tables

A table without the sharding key's column is taken to be the same on every shard. A statement
that only reads it runs on one shard. One that writes it runs on all of them, in two phases, so
either every copy has the write or none does. The client gets the first shard's reply, and pgcat
checks that the others wrote as many rows and returned the same ones: if not, the client gets
error `XX001` and every shard rolls back.

What to know:

- Each shard runs the statement itself, so the copies only stay the same if the statement writes
  the same rows everywhere. `now()` is each shard's own clock, `random()` and a sequence's next
  value are each shard's own, and a subquery reads the shard's copy of what it reads. Send the
  values instead: `VALUES (7, 'Togo')`.
- It can't read a sharded table: each shard would write what its own rows say.
- `COPY ... FROM` a file or a program, `COPY (... RETURNING ...) TO` and `PREPARE` of such a
  write are refused.
- `CREATE`, `ALTER`, `DROP`, `LOCK`, `DO` and `CALL` aren't run on every shard: they go to one,
  as a statement that names no sharded table does. Change the tables on each shard yourself.
- A client that chose its shard writes that shard's copy only.

#### Transactions on several shards

In transaction mode, on a pool with no plugins, a `BEGIN` or a `START TRANSACTION` that a client
sends alone begins a transaction that pgcat keeps: as a simple query, or over the extended protocol
bound once and executed once in a batch of its own, as drivers send a prepared `BEGIN`. No shard
has a part in it until a statement is for that shard. Then one of the shard's connections begins
the transaction too, as the client began it, and is the client's until the transaction ends: a
transaction holds one connection of every shard it has reached. Statements with a sharding key run
on their key's shard, and statements for every shard run on all of them, all in the one
transaction. A statement that names no sharded table runs on a shard the transaction is on
already, or joins a random one.

- `COMMIT` commits on every shard the transaction reached: in two phases with
  [`two_phase_commit`](#two_phase_commit), so that all commit or none does, and one after another
  without it. A transaction on one shard just commits.
- `ROLLBACK` rolls every shard back. So does a client that leaves.
- `SAVEPOINT`, `RELEASE` and `ROLLBACK TO` run on every shard the transaction reached. A shard
  that joins later makes the savepoints that still stand before anything else.
- `SET`, `SET LOCAL`, `RESET` and `SET CONSTRAINTS` run on every shard the transaction reached,
  and on the ones that join later.
- After an error, every statement gets error `25P02` until a `ROLLBACK` or a `ROLLBACK TO`, as in
  Postgres, whichever shard failed. A `COMMIT` then rolls back, and says `ROLLBACK`.

What to know:

- Each shard's part is a transaction of its own. There is no snapshot of all shards: a statement
  on one shard can see what another transaction committed after this one read another shard,
  whatever the isolation level.
- Two transactions that wait for each other's rows on different shards wait for good: no shard
  sees both. Write shards in one order, or give the shards a `lock_timeout`.
- Size the pool for it: each client in a transaction holds up to one connection per shard.
- `BEGIN`, `COMMIT`, `ROLLBACK`, the savepoint statements and `SET` have to be sent alone, as
  `BEGIN` is, as drivers send them, prepared or not. In a query of several statements or in a
  batch with others they are refused, and so are `PREPARE TRANSACTION` and `AND CHAIN`.
- pgcat answers `BEGIN`, and `SET` while no shard has joined: a `SET` that is wrong fails the
  first statement that reaches a shard. The client gets no `ParameterStatus` for a `SET`, and a
  `SET` of the session doesn't outlive the transaction.
- A `LOCK`, a cursor (`DECLARE`), `set_config()` and a temporary table are one shard's: the
  shard of the last sharding key. On a sharded table, `LOCK` and `DECLARE` are refused.
- A cursor a driver opens for a bound statement (a portal) stays on its shard, whatever the
  other shards run between its fetches.
- A batch of several statements (a driver's `executemany`, a pipeline) runs on one shard: the
  one of its sharding keys. A batch with keys of several shards is refused (error `0A000`).
- A client that idles in the transaction longer than `idle_client_in_transaction_timeout` loses
  its connection, and so does one whose pool a reload changed. A shutdown waits for the
  transaction to end, as for any other.
- A transaction begun otherwise (in a query of several statements, in a batch with others, by a
  client that chose its shard, in session mode, with plugins) is one shard's, as with any other
  `default_shard`: the shard of its first sharding key. It refuses statements for every shard
  and for another shard (error `0A000`), and so does a query of several statements with keys of
  several shards.

A `SELECT` that pgcat runs itself is run by [DataFusion](https://datafusion.apache.org/), whose
SQL isn't Postgres's in everything:

- It reads columns of the types `boolean`, `smallint`, `integer`, `bigint`, `real`,
  `double precision`, `numeric(precision, scale)` of up to 38 digits, `text`, `varchar`, `uuid`,
  `date`, `time`, `timestamp` and `timestamptz`. Unconstrained `numeric` columns (or `numeric(p, s)` with
  more than 38 digits) are carried as exact text for pass-through projections, `IS [NOT] NULL`,
  `count(col)`, and `count(DISTINCT col)`, and refused with `0A000` in comparisons, sorts,
  `GROUP BY`, join keys, `DISTINCT`, `UNION`, arithmetic, or other aggregates. A statement that
  reads a column of another type fails.
- Times are in the session's `TimeZone`, as Postgres's are: a `timestamptz` as it comes back, its
  date, time of day and parts, `date_trunc`, `AT TIME ZONE`, and a time without a zone next to a
  `timestamptz` (`'2024-06-01'`, a date, a `timestamp`, or a parameter sent as text without a
  zone). A `TimeZone` pgcat can't read, a POSIX rule such as `EST5EDT,M3.2.0,M11.1.0`, fails with
  `0A000`, and so do `to_char` and a time, a timestamp or a date cast to text (`placed::text`,
  `'on ' || day`), whose formats aren't Postgres's.
- A `varchar` or a `uuid` is read as `text`. A string or a parameter compared with a `uuid`
  column (`=`, `<>`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM`, `IN`, `BETWEEN`) is read as a
  uuid in any spelling Postgres accepts. Compared with the column cast to text (`u::text`), it
  matches only as Postgres writes a uuid: in lowercase, with its hyphens.
- Integer arithmetic is Postgres's: an integer literal is an `integer` if it fits one, a result
  past its type's range fails with `22003`, and a division by zero with `22012`. The `sum` of a
  `bigint` is a `numeric`. The `abs` of the lowest value of its type, and a cast to a narrower
  integer type of a value past its range, fail with `0A000`.
- Float arithmetic is Postgres's too: a `real` next to an integer or a `numeric`, and a
  `double precision` next to a `numeric`, is a `double precision`, a result past the type's range
  (or that comes to 0 of numbers that aren't) fails with `22003`, and a division by zero with
  `22012`. `round` of a float rounds half to even, and a float's text (`x::text`, `x || 'a'`) is
  Postgres's. A cast to `char(n)` or `bpchar`, or a `char(n)` literal, fails with `0A000`. `ln`,
  `log`, `log10`, `sqrt` and `exp` of a float fail as Postgres's do (`2201E`, `2201F`, `22003`);
  `power` of floats fails with `0A000`. A float's `-0` is `0` when sorted, grouped, partitioned or
  counted distinct.
- The `avg` of integers or of numerics is Postgres's `numeric`, with its decimals, but only as it
  is, compared (in `WHERE` or `HAVING`), ordered by, or rounded to a constant number of decimals
  (`round(avg(x), 2)`). Any other use of it fails with `0A000`: in another expression (`avg(x) * 2`,
  `coalesce(avg(x), 0)`), in an aggregate or a join of a subquery's avg, in a `DISTINCT` or a
  `UNION`, and as `avg(DISTINCT x)` next to another aggregate.
- A date or a timestamp that is `infinity` fails. An error of DataFusion's has the code `0A000`.
- A parameter's type is the one the shards say it has (pgcat asks one of them to describe the
  statement). `ANY(ARRAY[$1, $2])` isn't planned: write `IN ($1, $2)`.
- Two aggregates whose only difference is a cast (`sum(x), sum(x::int)`) fail with `0A000`.
- Text is ordered byte by byte, not by the database's collation.
- Numeric division (`/` with a `numeric` operand) fails with `0A000`.
- An interval is refused with `0A000` where Arrow's answer differs from Postgres's: as an output
  column, and compared (also in `IN` and `BETWEEN`), ordered, made `DISTINCT`, grouped, joined on,
  cast to text, passed to `min` or `max`, or in a window's `PARTITION BY` or `ORDER BY`.
- Operations whose `numeric` scale or type differs from Postgres's are refused with `0A000`:
  `trunc`, `round`, `ceil`, `ceiling` or `floor`, with one argument, of a `numeric` with a
  positive scale; `round` or `trunc` of a `numeric` to a number of decimals that isn't a
  constant; `CASE`, `COALESCE`, `least` or `greatest` mixing `numeric` scales, or a `numeric`
  with another type; `stddev` or `variance` (in any form, also as a window function) of an
  integer or a `numeric`; unconstrained `numeric` casts and typed literals (`x::numeric`,
  `NUMERIC '1.5'`); and `power`, `pow`, `sqrt`, `exp`, `ln`, `log`, `log10` or `log2` of a
  `numeric`.
- A function that DataFusion doesn't have fails the statement.

### scatter_memory_limit
```
path: pools.<pool_name>.scatter_memory_limit
default: 67108864 # 64 MiB
```

The most memory, in bytes, that one statement keeps in RAM when pgcat runs it on the rows of every
shard (`default_shard = "all"`, with the `datafusion` feature): the rows read from the shards, and
DataFusion's own sort, group and join state. When `scatter_disk_limit` is non-zero, shard rows and
operators that support spilling (sorts, grouped aggregations, `DISTINCT`, sort-merge equijoins,
nested-loop joins, materialized CTEs) spill to temporary files in the OS temp directory (`TMPDIR`)
once they reach this limit, and temporary files are removed when the statement finishes, fails, or
the client disconnects.

Operators that cannot spill in DataFusion still fail cleanly with error `54000` when they exceed
this limit: `CROSS JOIN`, null-aware anti-joins such as `NOT IN` over a nullable subquery (which
stay on `HashJoin`), range-only joins (`PiecewiseMergeJoin`), `ORDER BY ... LIMIT N` when `N` is
large enough that the `TopK` heap exceeds the limit, ungrouped aggregations with growing
accumulator state (such as `array_agg`, `string_agg`, or `count(DISTINCT ...)` without `GROUP BY`),
and `WITH RECURSIVE` CTEs. Window functions (`OVER (...)`) do not spill or account their partition
buffer against `scatter_memory_limit`: shard-row spilling still bounds input buffering and any
`SortExec` beneath the window still spills, so memory is bounded by the largest `PARTITION BY`
partition (or the full input if there is no `PARTITION BY` and the frame is unbounded). Most
statements need a few hundred kilobytes at least.

A row of a `COPY` that pgcat splits is no longer than this either.

### scatter_disk_limit
```
path: pools.<pool_name>.scatter_disk_limit
default: 1073741824 # 1 GiB
```

The most temporary disk space, in bytes, that one statement may write when spilling past
`scatter_memory_limit`. Temporary files are placed in the OS temp directory (`TMPDIR`) and removed
when the statement ends, fails, or the client disconnects. A statement that needs more disk space
fails with error `54000`. Set to `0` to disable spilling so statements that exceed
`scatter_memory_limit` fail immediately with error `54000` instead of writing to disk.

### scatter_query_concurrency
```
path: general.scatter_query_concurrency
default: 16
```

The most statements that pgcat runs on the rows of every shard (with the `datafusion` feature) at
once, in the whole process and across all pools. Each may use its pool's `scatter_memory_limit` of
memory and `scatter_disk_limit` of disk, so these limits times this number bound what they take in
all: 1 GiB of memory and 16 GiB of disk with the defaults. A statement that finds this many already
running fails at once with error `53000`, before any shard is asked for its rows; the client may retry
it. A statement holds its slot until it ends, so a client that reads a result slowly holds it for as
long as it reads. Must be greater than 0. A reload counts for the statements that start after it;
lowering it doesn't stop those already running.

### sharding_function
```
path: pools.<pool_name>.sharding_function
default: "pg_bigint_hash"
```

So what if you wanted to implement a different hashing function,
or you've already built one and you want this pooler to use it?
Current options:
`pg_bigint_hash`: PARTITION BY HASH (Postgres hashing function)
`sha1`: A hashing function based on SHA1

Or your own, as a `.wasm` module, in a pgcat built with the `wasm` feature:

```toml
[pools.<pool_name>.sharding_function.wasm]
path = "/etc/pgcat/router.wasm"
sha256 = "eb4b391a..."   # of the file, in hex
```

The module is given a sharding key and the number of shards, and returns the shard. A key it
returns no shard for is refused with SQLSTATE `0A000`. See [Wasm modules](docs/wasm-modules.md)
for what the module has to export, and its limits (`fuel`, `memory_bytes`).

### sharding_key_type
```
path: pools.<pool_name>.sharding_key_type
default: "int"
```

The type of the pool's sharding keys: how a key is read from a query, a bound parameter,
`SET SHARDING KEY`, `sharding_key_regex` and, with `shard_by_tenant`, an identity's tenant.
`int`: a whole number (`smallint`, `integer`, `bigint`)
`uuid`: a UUID
`text`: text (`text`, `varchar`), hashed as UTF-8, so the database has to use that encoding

With `pg_bigint_hash`, a key lands where Postgres puts it in a table partitioned by hash on a
column of that type. Changing the type moves keys to other shards.

A key is hashed from the bytes the client sent. With a `client_encoding` other than UTF8, or with
`standard_conforming_strings` off, a text key can hash differently from the value Postgres stores.
A `text` key written to a `varchar(n)` column with trailing spaces past `n` is hashed with them,
but Postgres strips them, so the row lands on another shard than later reads of it look in. In a
pool whose `default_shard` isn't `all`, a multi-row `INSERT` whose keys pgcat can't read goes to
the default shard.

### auth_query
```
path: pools.<pool_name>.auth_query
default: <UNSET>
example: "SELECT $1"
```

Query to be sent to servers to obtain the hash used for md5 authentication. The connection will be
established using the database configured in the pool. This parameter is inherited by every pool
and can be redefined in pool configuration.

### auth_query_user
```
path: pools.<pool_name>.auth_query_user
default: <UNSET>
example: "sharding_user"
```

User to be used for connecting to servers to obtain the hash used for md5 authentication by sending the query
specified in `auth_query_user`. The connection will be established using the database configured in the pool.
This parameter is inherited by every pool and can be redefined in pool configuration.

### auth_query_password
```
path: pools.<pool_name>.auth_query_password
default: <UNSET>
example: "sharding_user"
```

Password to be used for connecting to servers to obtain the hash used for md5 authentication by sending the query
specified in `auth_query_user`. The connection will be established using the database configured in the pool.
This parameter is inherited by every pool and can be redefined in pool configuration.

### automatic_sharding_key
```
path: pools.<pool_name>.automatic_sharding_key
default: <UNSET>
example: "data.id"
```

Automatically parse this from queries and route queries to the right shard!
`table.column` is the sharding key of one table, `*.column` of every table that has the column.

Key inference needs `query_parser_enabled` and `query_parser_read_write_splitting`.

A key is read as the pool's `sharding_key_type`.

At startup, before serving clients, and again at every reload (the admin command `RELOAD`, `SIGHUP`,
or an `autoreload` that finds the configuration changed), pgcat reads the tables of the pool's first
shard from `pg_catalog`. During a reload, the previously loaded schema stays in use until the new
one is loaded (and remains in use if `pg_catalog` can't be read). If the initial load at startup
fails, statements on a `default_shard = "all"` pool are refused with error `0A000` until a reload
succeeds. A table with the column is sharded; one without it is omnisharded (every shard holds
all of it). pgcat logs how many tables it found of each kind, and warns about sharded tables whose
column isn't of `sharding_key_type`. With `default_shard = "all"`, a statement without a key that
names a sharded table runs on every shard, and so does one that writes an omnisharded table.

Tables and views created or changed on the database afterwards aren't seen until the next reload.
Until then they count as not sharded. A view or materialized view that depends on a sharded table
(directly or through other views) is refused with error `0A000` when `default_shard = "all"`; a
view over only reference tables still runs on one shard.

### idle_timeout
```
path: pools.<pool_name>.idle_timeout
default: 40000
```

Idle timeout can be overwritten in the pool. Must be greater than 0.

### connect_timeout
```
path: pools.<pool_name>.connect_timeout
default: 3000
```

Connect timeout can be overwritten in the pool. Must be greater than 0.

## `pools.<pool_name>.users.<user_index>` Section

### username
```
path: pools.<pool_name>.users.<user_index>.username
default: "sharding_user"
```

PostgreSQL username used to authenticate the user and connect to the server
if `server_username` is not set.

### password
```
path: pools.<pool_name>.users.<user_index>.password
default: "sharding_user"
```

PostgreSQL password used to authenticate the user and connect to the server
if `server_password` is not set.

### server_username
```
path: pools.<pool_name>.users.<user_index>.server_username
default: <UNSET>
example: "another_user"
```

PostgreSQL username used to connect to the server.

### server_password
```
path: pools.<pool_name>.users.<user_index>.server_password
default: <UNSET>
example: "another_password"
```

PostgreSQL password used to connect to the server.

### pool_size
```
path: pools.<pool_name>.users.<user_index>.pool_size
default: 9
```

Maximum number of server connections that can be established for this user.
The maximum number of connection from a single Pgcat process to any database in the cluster
is the sum of pool_size across all users.

### min_pool_size
```
path: pools.<pool_name>.users.<user_index>.min_pool_size
default: 0
```

Minimum number of idle server connections to retain for this pool.

### reserve_pool_size
```
path: pools.<pool_name>.users.<user_index>.reserve_pool_size
default: 0
```

More server connections, over `pool_size`, for a client that has waited half its `connect_timeout`
for one. They're closed like the others, at `idle_timeout`: until then `current_connections`
can be up to `pool_size` + `reserve_pool_size`.

### statement_timeout
```
path: pools.<pool_name>.users.<user_index>.statement_timeout
default: 0
```

Maximum query duration. Dangerous, but protects against DBs that died in a non-obvious way.
0 means it is disabled.

With `two_phase_commit`, `statement_timeout` also bounds the commit phase:
- If it expires while a participant is running `PREPARE TRANSACTION`, pgcat cancels that participant, rolls back the decider and all other prepared participants, and returns `57014` (`pool statement timeout`).
- If it expires while the decider's `COMMIT` is in flight, pgcat cannot know whether the decider committed or rolled back: it closes the decider connection, leaves the prepared participants for recovery to resolve once the decider's outcome is known, and returns `40003` (`statement timeout while committing; transaction outcome unknown`).

### connect_timeout
```
path: pools.<pool_name>.users.<user_index>.connect_timeout
default: <UNSET> # milliseconds
```

How long the client waits to obtain a server connection before aborting (ms). Must be greater than 0.
This is similar to PgBouncer's `query_wait_timeout`.
If unset, uses the `connect_timeout` defined globally.

## `pools.<pool_name>.shards.<shard_index>` Section

Each pool must define at least one shard.

### servers
```
path: pools.<pool_name>.shards.<shard_index>.servers
default: [["127.0.0.1", 5432, "primary"], ["localhost", 5432, "replica"]]
```

Array of servers in the shard, each server entry is an array of `[host, port, role]`

A host that starts with a slash is the directory of the server's UNIX socket, as for libpq:
`["/var/run/postgresql", 5432, "primary"]` connects to `/var/run/postgresql/.s.PGSQL.5432`.
There's no TLS over a UNIX socket.

### database
```
path: pools.<pool_name>.shards.<shard_index>.database
default: "shard0"
```

Database name (e.g. "postgres")

### mirrors
```
path: pools.<pool_name>.shards.<shard_index>.mirrors
```

Removed. Earlier versions of PgCat sent a copy of a server's traffic to the mirrors listed here.
This version doesn't mirror traffic, and refuses a config that still sets `mirrors`: remove the
setting before upgrading. To try a pool's reads on other servers, see
[`shadow_reads`](#shadow_reads), which repeats a sample of the reads on the shards a pool is being
resharded to.

## `pools.<pool_name>.reshard` Section

The shards the pool's rows move to, while its clients keep using it: see
[Moving a pool to new shards](#moving-a-pool-to-new-shards). The pool needs
[`automatic_sharding_key`](#automatic_sharding_key): it says which shard a row moves to.

### max_wal_bytes
```
path: pools.<pool_name>.reshard.max_wal_bytes
default: 1073741824
```

The most bytes of WAL an old shard may keep for the move. While rows move, each old shard keeps the
WAL the new shards haven't applied yet. If they fall this far behind, the move is ended (as with
`RESHARD ABORT`) before the old shard's disk fills. Set `max_slot_wal_keep_size` on the old shards
too: it does the same when pgcat can't, and pgcat warns at `RESHARD START` if it is `-1`.

### shadow_reads
```
path: pools.<pool_name>.reshard.shadow_reads
default: 0
```

While the pool's rows are moving to the new shards, the SELECTs its clients send can also run on
the new shards, to compare the two before the pool is cut over. This is how many of them may run at
once, for each user of the pool; 0 runs none. They start once every old shard is `streaming`. A
read that finds none free is dropped and counted, never queued.

A read is repeated when one sharding key sent it to one shard (automatic sharding, or the tenant of
`shard_by_tenant`) and it ran outside a transaction, in the simple or the extended protocol. Writes,
`SELECT ... FOR UPDATE`, reads of every shard, reads of two keys and statements pgcat answers itself
are not. It needs `query_parser_enabled` and `query_parser_read_write_splitting`, and for the
extended protocol the prepared statement cache.

The new shard is asked after the client has its answer, in a `BEGIN READ ONLY` transaction that is
rolled back, and its rows are dropped unread: a shadow read can't delay, fail or change what the
client gets. Rows are not compared, only how long each side took and how each failed. A shadow read
costs pgcat and the new shard about what the read itself does, so start low.

The new shard doesn't get the client's session: its `SET`s aren't applied (the tenant parameter of
`identity_tenant_parameter` is), and a function that writes fails with `25006`.

Metrics, on the Prometheus page while a pool has shadow reads:

| Metric | Labels | Meaning |
|---|---|---|
| `pgcat_shadow_read_duration_seconds` | `pool`, `user`, `side` | Histogram of how long the repeated reads took on the pool's shard (`side="source"`) and on the new one (`side="target"`). Only reads the new shard answered are counted, on both sides. |
| `pgcat_shadow_reads_total` | `pool`, `user`, `source`, `target` | Repeated reads by how each side went: `ok` or the SQLSTATE of its error. For `target`, `08006` is a lost connection or the pool's `statement_timeout`, `53300` no connection. |
| `pgcat_shadow_reads_dropped_total` | `pool`, `user` | Reads not repeated because `shadow_reads` were running. |

A traced statement's shadow read is exported as a `pgcat.shadow_read` span in the same trace, next
to its `pgcat.statement` span, with the new shard in `pgcat.shard`, its duration and its SQLSTATE.

### shards
```
path: pools.<pool_name>.reshard.shards.<shard_index>
```

The new shards, written like the pool's [`shards`](#poolspool_nameshardsshard_index-section):
`servers` and `database` for each. Must define at least one shard.

### Moving a pool to new shards

All of it is done in the admin database, on a pool in transaction mode. With several pgcat
instances in front of the pool, steps 5 and 6 are `pgcatctl cutover`, which moves the clients of
all of them at once: see [the control plane](docs/control-plane.md).

1. Create the new shards' databases with every table the old shards have, empty, and the pool's
   users. The old shards need `wal_level = logical`, and a free replication slot and WAL sender
   each.
2. Add the `reshard` section to the pool and `RELOAD`.
3. `RESHARD START <pool>,<user>`: the user copies the rows, so it has to be allowed to replicate
   (`REPLICATION`) and to read and write every table, and should be allowed to set
   `session_replication_role`: see [Triggers on the new shards](#triggers-on-the-new-shards). It
   is refused if a new shard lacks a table, has rows in one, or has something that would change the
   rows moved there. Nothing is left behind by a refusal.
4. `RESHARD STATUS` until every old shard is `streaming` with a small `lag_bytes`.
5. `RESHARD CUTOVER <pool>`: the pool's clients move to the new shards.
6. Make the new shards the pool's `shards` in the file, delete its `reshard` section, change
   nothing else in the pool, and `RELOAD`. Until then a `RELOAD` leaves the pool as it is and says
   so, and `RESHARD STATUS` shows it `done`.
7. The old shards are left as they were at the cutover. Drop them when you are sure. A `RELOAD`
   of the old file after step 6 puts the pool back on them, without the rows written since.

#### Triggers on the new shards

The rows are moved as a subscription of Postgres' logical replication would apply them: on the new
shards they are written with `session_replication_role = replica`, set only for the transactions
that write them (a client cut over to the new shards gets a connection in the role it would have
anyway). So an ordinary trigger or rule doesn't fire again on rows the old shards fired for, an
`ENABLE REPLICA` or `ENABLE ALWAYS` trigger fires for every row copied and every change after, and
foreign keys aren't checked again. A user may set it if it is a superuser, or on PostgreSQL 15 and
later after `GRANT SET ON PARAMETER session_replication_role TO <user>`. `RESHARD START` looks
whether the user may on every new shard, and logs which role the rows are written in.

If it may not, the rows are written as a client's would be, and `RESHARD START` is refused while a
table on a new shard has a trigger that is enabled (`ENABLE`), which would fire again, or
`ENABLE REPLICA`, which wouldn't fire: give the user the right, or disable the trigger
(`ALTER TABLE ... DISABLE TRIGGER`) until the cutover. Foreign keys are checked then: a row the
copy writes before the row it refers to fails the move.

Either way, it is refused while a table on a new shard has:

- a rule that would fire (`ENABLE` or `ENABLE ALWAYS` ones without the role, `ENABLE REPLICA` or
  `ENABLE ALWAYS` ones with it): a subscription fires none;
- row-level security that applies to the user: it would refuse rows, or hide them from the changes
  that follow, which would then change nothing. Give the user `BYPASSRLS` until the cutover;
- a `GENERATED ALWAYS` identity column, which refuses the old shards' values: make it
  `GENERATED BY DEFAULT` until the cutover.

A new shard's generated columns are computed there, and its defaults fill only the columns the old
shards don't have, as for a subscription. Sequences aren't moved: set those of the new shards past
the values moved there before the cutover.

`RESHARD STATUS` has a row for each old shard:

| column | |
|---|---|
| `database`, `shard` | The pool and the old shard. |
| `state` | `copying` the rows the shard had at the start, `streaming` the changes made since, `done` once the pool is cut over, or `failed`. |
| `copied` | The rows copied so far. |
| `lag_bytes` | The bytes of WAL the new shards are behind, once they follow the shard. |
| `retained_wal_bytes` | The bytes of WAL the shard keeps for the move: see [`max_wal_bytes`](#max_wal_bytes). |
| `error` | Why the move failed. |

A shard that stays `copying` with nothing copied usually waits for a transaction someone holds open
on its server, in any database: the copy starts once every transaction open at `RESHARD START` has
ended.

The same is reported for Prometheus as `pgcat_reshard_lag_bytes` and
`pgcat_reshard_retained_wal_bytes`, with the labels `pool` and `shard`, while the move runs.

**The cutover.** The pool is paused: clients wait instead of getting a server, and those in a
transaction finish it. Once no client has a server of the old shards and the new shards have
applied everything the old ones committed, the pool resumes on the new shards: a fraction of a
second, when the new shards follow closely. If it takes more than 5 seconds (a client keeps a
transaction open, or the new shards are behind), or an old shard has a prepared transaction, the
pool resumes on the old shards and `RESHARD CUTOVER` says why: nothing is lost, try again. A
statement that was already on its way to a shard when the pool paused may be refused with an error
that says to send it again. `RESUME` and `RESHARD STATUS` wait while a cutover runs.

**Ending a move.** `RESHARD ABORT <pool>` stops a move that isn't cut over: the pool stays on the
old shards, which keep nothing of it (the replication slots and the publication `pgcat_reshard` are
dropped), and `RELOAD` applies to the pool again. A move also ends, as `failed`, when a shard can't
be copied or followed any more, or keeps more WAL than `max_wal_bytes`: `RESHARD STATUS` and the
log say why, the clients go on, on the old shards, and `RESHARD ABORT` clears it. A move isn't
resumed: empty the new shards' tables and `RESHARD START` again.

**`RELOAD` during a move** applies to every other pool. For the pool that moves it is refused, with
the reason, if the file has changed that pool: `RESHARD CUTOVER` or `RESHARD ABORT` first. That
includes `max_wal_bytes` and `shadow_reads`. What the file says then is applied when the move is
aborted.

What to know:

- The pool is on the new shards only in this pgcat's memory until step 6: a pgcat restarted with
  the old file uses the old shards, and other pgcat instances in front of the same shards are not
  cut over. All of the pool's traffic has to go through this one pgcat, from `RESHARD START` until
  the file says the new shards everywhere. `pgcatctl cutover` has neither limit: it cuts every
  instance over and writes the file, and an instance with `control_port` set refuses
  `RESHARD CUTOVER`.
- With a wasm `sharding_function`, a row whose key the module gives no shard among the new ones
  fails the move.
- The new shards' tables have to exist and be empty at `RESHARD START`. Rows left there by a move
  that was aborted or failed aren't removed.
- A move that was aborted or failed, or whose pgcat stopped, starts over: the replication slots
  are temporary and go with it.
- Every table needs a primary key or `REPLICA IDENTITY FULL`. With `REPLICA IDENTITY FULL` the
  columns have to be comparable (`jsonb`, not `json`), and the table needs an index on the new
  shards that finds its rows: without one every `UPDATE` and `DELETE` is a sequential scan there,
  and the new shards fall behind a busy table.
- `DDL` and `TRUNCATE` on the pool's tables have to wait until the move is over. A `TRUNCATE` on
  an old shard ends the move.
- A row's sharding key isn't `NULL`, and doesn't change unless it is part of the table's replica
  identity. If it isn't part of it, a `DELETE` goes to every new shard, so a row deleted and
  inserted again with the same primary key under another sharding key during the move can be lost:
  put the sharding key in the primary key, or use `REPLICA IDENTITY FULL`.
- Primary keys have to be unique across the old shards: two shards' rows can land on one new shard.
- A text sharding key with a backslash, a tab or a newline can't be copied.
- Sequences aren't moved: set them on the new shards before the cutover.
- An old shard's transactions are applied on the new shards together, about 1 MB of SQL at a
  time, held in memory. One transaction is never split: a huge one is held whole, and one that
  takes longer to apply than the old shard's `wal_sender_timeout` ends the move.
- Each user's `pool_size` is its pool size on the new shards too. The copy takes a connection to
  each new shard for each old shard, so the user that replicates needs a `pool_size` above the
  number of old shards.
- A client that chooses its shard by number (`SET SHARD TO`, or a `shard_id` comment) chooses among
  the old shards before the cutover and among the new ones after, and isn't told. Use sharding keys
  for the pool while it moves.
- What an old shard commits after the cutover isn't moved: a statement pgcat gave up on that the
  server still runs, or a client that doesn't go through this pgcat.
- pgcat keeps its connections to the old shards until step 6.

## `pools.<pool_name>.plugins.<name>` Sections

Besides the built-in plugins, an executable embedding pgcat can register plugins that a pool turns
on and configures in its own `[pools.<pool_name>.plugins.<name>]` section, or inherits from a global
`[plugins.<name>]` one (see `docs/plugin-registration.md`). The plugin registered under that name
defines the section's settings. pgcat refuses to start, and a reload keeps the previous config, if
no plugin of that name is registered (the standalone `pgcat` binary registers one, `wasm`, when it
is built with the `wasm` feature; the images `Dockerfile` and `Dockerfile.dev` build and the deb
package are built without it, and refuse every such section), if the plugin
refuses the section, or if an enabled section applies to a pool without `query_parser_enabled`.
Such a plugin can verify the pool's `SET PGCAT_IDENTITY` tokens; a pool where more than one plugin
would verify them is refused the same way. Each such plugin starts
once, when pgcat starts, and pgcat doesn't start if one fails to or takes longer than 60 seconds. A
reload never starts one: a plugin that needs to have started on a pool fails closed on a pool a
reload first turns it on for. Logs show whether each such plugin is enabled, not its settings,
with one exception: a value the plugin can't parse is quoted in the error that fails the config.
Keep secrets out of plugin sections.

pgcat counts the plugin errors clients got, for every plugin, built-in or registered, in the
`/metrics` counter `pgcat_hook_errors_total{plugin,hook,sqlstate}`. A plugin's decisions
(`Deny`, which a plugin may count in its own metrics) and pgcat's own refusals aren't counted.
Each label takes fixed values, never a message, a token or a tenant:

- `plugin`: the name a plugin was registered under, or a built-in's (`testing`,
  `query_logger`, `intercept`, `table_access`). It's the plugin whose hook failed, the one running
  when the plugin chain timed out, and, for a planned statement's later hooks, the one that planned
  it. `none` for `PH002` (no hook ran) and for a statement no plugin is known to have planned.
- `hook`: `verify_identity` (a `SET PGCAT_IDENTITY` token, or a client's identity verified again
  after a reload changed its verifier), `query` and `parse` (the plugin chain on a simple Query or a
  Parse), and a planned statement's `execute`, `checkout`, `bind`, `param_description`,
  `row_description` and `rows`.
- `sqlstate`: the client's: `PH001` (timed out), `PH002` (no free hook slot), `28000` (the verifier
  refused a `SET PGCAT_IDENTITY` token), `0A000` (it refused, after a reload, the identity a client
  held, which ends the session), `42501` (a plugin's error denied the statement), `XX000`, or a code
  the plugin chose. A code that isn't five of `[0-9A-Z]` is counted as `XX000`.

### wasm

```
path: pools.<pool_name>.plugins.wasm, or plugins.wasm for every pool
default: <UNSET>
```

Runs a `.wasm` module on the pool's statements: it allows, refuses or rewrites each. The module
can't reach anything outside itself, runs off the async worker threads under the pool's
`plugin_hook_timeout`, and a call that times out, runs out of `fuel` or `memory_bytes`, or crashes
fails its statement only. The section turns it on: it has no `enabled`.

```toml
[plugins.wasm]
path = "/etc/pgcat/policy.wasm"
sha256 = "77a63f82..."     # of the file, in hex
fuel = 10000000            # default: about one unit per instruction, for each call
memory_bytes = 67108864    # default: 64 MiB, for each call
```

A `RELOAD` with another `path` or `sha256` swaps the module while sessions stay open. See
[Wasm modules](docs/wasm-modules.md).
