\set cid random(1, :scale)
SELECT a.customer_id, a.region, count(o.order_id) AS order_cnt, sum(o.amount) AS order_sum
FROM accounts a
JOIN orders o ON a.customer_id = o.customer_id
WHERE a.customer_id = :cid
GROUP BY a.customer_id, a.region;
