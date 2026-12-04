-- E2E pipeline: totals by customer from shop.orders; updating aggregate, so the sink deletes retracted rows.

INSERT INTO shop.totals
SELECT customer, count(*) AS orders, sum(amount) AS amount
FROM shop.orders
GROUP BY customer;
