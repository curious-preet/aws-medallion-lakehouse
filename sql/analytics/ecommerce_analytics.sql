-- ============================================================
-- AWS Medallion Lakehouse - E-commerce Analytics
-- Engine: Amazon Athena
-- Source: Gold-layer Apache Iceberg tables
-- Run each query individually.
-- ============================================================


-- 1. EXECUTIVE SALES KPIs
-- Delivered orders, item revenue, freight and average order value.

SELECT
    COUNT(*) AS delivered_orders,
    ROUND(SUM(total_item_value), 2) AS item_revenue,
    ROUND(SUM(total_freight_value), 2) AS freight_value,
    ROUND(SUM(total_order_item_value), 2) AS total_order_value,
    ROUND(AVG(total_order_item_value), 2) AS average_order_value
FROM ecommerce_gold.fact_order
WHERE order_status = 'delivered';


-- 2. MONTHLY SALES TRENDS
-- Track delivered orders and item revenue by purchase month.

SELECT
    DATE_TRUNC('month', order_date) AS sales_month,
    COUNT(*) AS total_orders,
    ROUND(SUM(total_item_value), 2) AS item_revenue,
    ROUND(SUM(total_freight_value), 2) AS freight_value,
    ROUND(AVG(total_order_item_value), 2) AS average_order_value
FROM ecommerce_gold.fact_order
WHERE order_status = 'delivered'
GROUP BY 1
ORDER BY sales_month;


-- 3. TOP 10 PRODUCT CATEGORIES
-- Uses the category associated with each historical product version.

SELECT
    c.product_category_name_english AS category,
    COUNT(*) AS items_sold,
    COUNT(DISTINCT f.order_id) AS total_orders,
    ROUND(SUM(f.item_revenue), 2) AS item_revenue
FROM ecommerce_gold.fact_order_item f
JOIN ecommerce_gold.dim_category c
    ON f.category_key = c.category_key
WHERE f.order_status = 'delivered'
GROUP BY c.product_category_name_english
ORDER BY item_revenue DESC
LIMIT 10;


-- 4. TOP 10 SELLERS BY REVENUE

SELECT
    f.seller_id,
    s.seller_city,
    s.seller_state,
    COUNT(DISTINCT f.order_id) AS total_orders,
    COUNT(*) AS items_sold,
    ROUND(SUM(f.item_revenue), 2) AS item_revenue
FROM ecommerce_gold.fact_order_item f
LEFT JOIN ecommerce_gold.dim_seller s
    ON f.seller_key = s.seller_key
WHERE f.order_status = 'delivered'
GROUP BY
    f.seller_id,
    s.seller_city,
    s.seller_state
ORDER BY item_revenue DESC
LIMIT 10;


-- 5. REVENUE BY CUSTOMER STATE
-- Use the customer version linked to each order.

SELECT
    COALESCE(c.customer_state, 'Unknown') AS customer_state,
    COUNT(*) AS total_orders,
    ROUND(SUM(f.total_item_value), 2) AS item_revenue,
    ROUND(AVG(f.total_order_item_value), 2) AS average_order_value
FROM ecommerce_gold.fact_order f
LEFT JOIN ecommerce_gold.dim_customer c
    ON f.customer_key = c.customer_key
WHERE f.order_status = 'delivered'
GROUP BY COALESCE(c.customer_state, 'Unknown')
ORDER BY item_revenue DESC;


-- 6. ORDER STATUS DISTRIBUTION
-- Include all order statuses for this operational view.

SELECT
    order_status,
    COUNT(*) AS total_orders,
    ROUND(
        100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
        2
    ) AS percentage_of_orders
FROM ecommerce_gold.fact_order
GROUP BY order_status
ORDER BY total_orders DESC;


-- 7. PAYMENT METHOD DISTRIBUTION
-- Payment value is separate from item revenue.

SELECT
    payment_type,
    COUNT(*) AS payment_records,
    COUNT(DISTINCT order_id) AS total_orders,
    ROUND(SUM(payment_value), 2) AS total_payment_value,
    ROUND(AVG(payment_installments), 2) AS avg_installments
FROM ecommerce_gold.fact_payment
GROUP BY payment_type
ORDER BY total_payment_value DESC;


-- 8. MONTHLY DELIVERY PERFORMANCE
-- On-time rate uses delivered orders with an estimated date.

SELECT
    order_date_key / 100 AS order_month_yyyymm,
    COUNT(*) AS delivered_orders,
    COUNT_IF(estimated_delivery_date_key IS NOT NULL)
        AS orders_with_estimate,
    COUNT_IF(is_late) AS late_orders,
    ROUND(AVG(actual_delivery_days), 2) AS avg_delivery_days,
    ROUND(AVG(delivery_delay_days), 2) AS avg_delay_days,
    ROUND(
        100.0 * COUNT_IF(is_within_sla)
        / NULLIF(
            COUNT_IF(estimated_delivery_date_key IS NOT NULL),
            0
        ),
        2
    ) AS on_time_rate_pct
FROM ecommerce_gold.fact_delivery
WHERE is_delivered = true
GROUP BY 1
ORDER BY order_month_yyyymm;


-- 9. DELIVERY PERFORMANCE BY CUSTOMER STATE

SELECT
    COALESCE(c.customer_state, 'Unknown') AS customer_state,
    COUNT(*) AS delivered_orders,
    ROUND(AVG(f.actual_delivery_days), 2) AS avg_delivery_days,
    COUNT_IF(f.is_late) AS late_orders
FROM ecommerce_gold.fact_delivery f
LEFT JOIN ecommerce_gold.dim_customer c
    ON f.customer_key = c.customer_key
WHERE f.is_delivered = true
GROUP BY COALESCE(c.customer_state, 'Unknown')
ORDER BY delivered_orders DESC;


-- 10. PRODUCT CATEGORY HISTORY
-- Inspect products that changed category or another tracked attribute.

SELECT
    p.product_id,
    p.product_key,
    c.product_category_name_english AS category,
    p.effective_from,
    p.effective_to,
    p.is_current
FROM ecommerce_gold.dim_product p
JOIN ecommerce_gold.dim_category c
    ON p.category_key = c.category_key
WHERE p.product_id IN (
    SELECT product_id
    FROM ecommerce_gold.dim_product
    GROUP BY product_id
    HAVING COUNT(*) > 1
)
ORDER BY p.product_id, p.effective_from;