SELECT *
FROM workspace.ecommerce.gold_product_sales
ORDER BY total_revenue DESC;
SELECT *
FROM workspace.ecommerce.gold_city_sales
ORDER BY total_revenue DESC;
SELECT *
FROM workspace.ecommerce.gold_payment_sales
ORDER BY total_revenue DESC;
SELECT
    product,
    total_revenue
FROM workspace.ecommerce.gold_product_sales
ORDER BY total_revenue DESC;
SELECT
    city,
    total_orders,
    total_revenue
FROM workspace.ecommerce.gold_city_sales
ORDER BY total_revenue DESC;
