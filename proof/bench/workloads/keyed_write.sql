\set cid random(1, :scale)
UPDATE accounts SET balance = balance + 1 WHERE customer_id = :cid;
