-- pool: psql_session
-- A session pool discards the session when its client leaves.
SELECT set_config('work_mem', '7777kB', false) AS set_work_mem;
SELECT set_config('role', 'psql_scenario_role', false) AS set_role;
\connect
SELECT 'work_mem' AS leaked, current_setting('work_mem') = '7777kB' AS present
UNION ALL SELECT 'role', current_user = 'psql_scenario_role';
