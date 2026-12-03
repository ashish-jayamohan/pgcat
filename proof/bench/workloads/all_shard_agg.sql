SELECT status, count(*) AS cnt, sum(amount) AS total FROM orders GROUP BY status ORDER BY status;
