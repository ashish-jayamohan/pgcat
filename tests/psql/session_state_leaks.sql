-- pool: psql_session
-- Session-level state other than settings and prepared statements.
-- A session pool resets the server connection with DISCARD ALL, as
-- PgBouncer's server_reset_query does by default.
CREATE TEMP TABLE psql_leaked_temp (x int);
SELECT pg_advisory_lock(777) AS took_lock;
DECLARE psql_held CURSOR WITH HOLD FOR SELECT 1;
LISTEN psql_leaked_channel;
\connect
SELECT 'temp_tables' AS leaked, count(*) FROM pg_class WHERE relname = 'psql_leaked_temp' AND relpersistence = 't'
UNION ALL SELECT 'advisory_locks', count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()
UNION ALL SELECT 'held_cursors', count(*) FROM pg_cursors
UNION ALL SELECT 'listening', count(*) FROM pg_listening_channels();
