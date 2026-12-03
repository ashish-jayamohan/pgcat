SELECT a.region, count(o.order_id) AS order_cnt, sum(o.amount) AS order_sum
FROM accounts a
JOIN orders o ON a.customer_id = o.customer_id
GROUP BY a.region
ORDER BY a.region;
