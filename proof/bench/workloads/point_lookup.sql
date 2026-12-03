\set cid random(1, :scale)
SELECT customer_id, region, balance FROM accounts WHERE customer_id = :cid;
