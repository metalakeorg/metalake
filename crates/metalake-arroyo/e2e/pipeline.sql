INSERT INTO shop.totals
SELECT customer, count(*) AS orders, sum(amount) AS amount
FROM shop.orders
GROUP BY customer;
