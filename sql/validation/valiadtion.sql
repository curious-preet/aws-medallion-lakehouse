-- ============================================================
-- AWS Medallion Lakehouse - Data Validation
-- Engine: Amazon Athena
-- Purpose: Validate row counts, keys, relationships and history
-- ============================================================

-- Run each query individually in Amazon Athena.
-- Database names used in this file:
--   ecommerce_bronze
--   silver
--   ecommerce_gold
--
-- Adapt these names to your environment where necessary.


-- ============================================================
-- 1. BRONZE ROW COUNTS
-- ============================================================
-- Purpose: Inspect raw ingestion volumes.
-- CDC files may contain multiple events for the same key.

SELECT 'customers' AS table_name, COUNT(*) AS row_count
FROM ecommerce_bronze.customers

UNION ALL

SELECT 'orders', COUNT(*)
FROM ecommerce_bronze.orders

UNION ALL

SELECT 'order_items', COUNT(*)
FROM ecommerce_bronze.order_items

UNION ALL

SELECT 'order_payments', COUNT(*)
FROM ecommerce_bronze.order_payments

UNION ALL

SELECT 'products', COUNT(*)
FROM ecommerce_bronze.products

UNION ALL

SELECT 'sellers', COUNT(*)
FROM ecommerce_bronze.sellers

UNION ALL

SELECT 'geolocations', COUNT(*)
FROM ecommerce_bronze.geolocations;


-- ============================================================
-- 2. SILVER ROW COUNTS
-- ============================================================
-- Purpose: Inspect validated and transformed datasets.

SELECT 'customers' AS table_name, COUNT(*) AS row_count
FROM silver.customers

UNION ALL

SELECT 'orders', COUNT(*)
FROM silver.orders

UNION ALL

SELECT 'order_items', COUNT(*)
FROM silver.order_items

UNION ALL

SELECT 'order_payments', COUNT(*)
FROM silver.order_payments

UNION ALL

SELECT 'products', COUNT(*)
FROM silver.products

UNION ALL

SELECT 'sellers', COUNT(*)
FROM silver.sellers

UNION ALL

SELECT 'geolocations', COUNT(*)
FROM silver.geolocations

UNION ALL

SELECT 'product_category_name_translation', COUNT(*)
FROM silver.product_category_name_translation

UNION ALL

SELECT 'marketing_qualified_leads', COUNT(*)
FROM silver.marketing_qualified_leads

UNION ALL

SELECT 'closed_deals', COUNT(*)
FROM silver.closed_deals;


-- ============================================================
-- 3. GOLD ROW COUNTS
-- ============================================================
-- Purpose: Validate dimensional model volumes.

SELECT 'dim_date' AS table_name, COUNT(*) AS row_count
FROM ecommerce_gold.dim_date

UNION ALL

SELECT 'dim_category', COUNT(*)
FROM ecommerce_gold.dim_category

UNION ALL

SELECT 'dim_payment_type', COUNT(*)
FROM ecommerce_gold.dim_payment_type

UNION ALL

SELECT 'dim_customer', COUNT(*)
FROM ecommerce_gold.dim_customer

UNION ALL

SELECT 'dim_seller', COUNT(*)
FROM ecommerce_gold.dim_seller

UNION ALL

SELECT 'dim_product', COUNT(*)
FROM ecommerce_gold.dim_product

UNION ALL

SELECT 'dim_lead', COUNT(*)
FROM ecommerce_gold.dim_lead

UNION ALL

SELECT 'fact_order', COUNT(*)
FROM ecommerce_gold.fact_order

UNION ALL

SELECT 'fact_order_item', COUNT(*)
FROM ecommerce_gold.fact_order_item

UNION ALL

SELECT 'fact_payment', COUNT(*)
FROM ecommerce_gold.fact_payment

UNION ALL

SELECT 'fact_delivery', COUNT(*)
FROM ecommerce_gold.fact_delivery

UNION ALL

SELECT 'fact_marketing_funnel', COUNT(*)
FROM ecommerce_gold.fact_marketing_funnel;


-- ============================================================
-- 4. SILVER-TO-GOLD RECONCILIATION
-- ============================================================
-- Purpose: Compare current Silver and Gold row counts.
-- Expected: difference = 0 for each fact in the POC.
-- Matching counts alone do not establish record-level equality.

WITH reconciliation AS (

    SELECT
        'orders' AS dataset,
        (SELECT COUNT(*) FROM silver.orders) AS silver_count,
        (SELECT COUNT(*) FROM ecommerce_gold.fact_order) AS gold_count

    UNION ALL

    SELECT
        'order_items',
        (SELECT COUNT(*) FROM silver.order_items),
        (SELECT COUNT(*) FROM ecommerce_gold.fact_order_item)

    UNION ALL

    SELECT
        'order_payments',
        (SELECT COUNT(*) FROM silver.order_payments),
        (SELECT COUNT(*) FROM ecommerce_gold.fact_payment)

    UNION ALL

    SELECT
        'delivery',
        (SELECT COUNT(*) FROM silver.orders),
        (SELECT COUNT(*) FROM ecommerce_gold.fact_delivery)

    UNION ALL

    SELECT
        'marketing_qualified_leads',
        (SELECT COUNT(*) FROM silver.marketing_qualified_leads),
        (SELECT COUNT(*) FROM ecommerce_gold.fact_marketing_funnel)

)

SELECT
    dataset,
    silver_count,
    gold_count,
    silver_count - gold_count AS difference,
    CASE
        WHEN silver_count = gold_count THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status
FROM reconciliation
ORDER BY dataset;


-- ============================================================
-- 5. DUPLICATE ORDER KEYS
-- ============================================================
-- Purpose: Verify one row per order in the order fact.
-- Expected: No rows returned.

SELECT
    order_id,
    COUNT(*) AS record_count
FROM ecommerce_gold.fact_order
GROUP BY order_id
HAVING COUNT(*) > 1;


-- ============================================================
-- 6. DUPLICATE ORDER ITEM KEYS
-- ============================================================
-- Purpose: Validate the composite grain of order items.
-- Expected: No rows returned.

SELECT
    order_id,
    order_item_id,
    COUNT(*) AS record_count
FROM ecommerce_gold.fact_order_item
GROUP BY
    order_id,
    order_item_id
HAVING COUNT(*) > 1;


-- ============================================================
-- 7. DUPLICATE PAYMENT KEYS
-- ============================================================
-- Purpose: Validate the composite grain of order payments.
-- Expected: No rows returned.

SELECT
    order_id,
    payment_sequential,
    COUNT(*) AS record_count
FROM ecommerce_gold.fact_payment
GROUP BY
    order_id,
    payment_sequential
HAVING COUNT(*) > 1;


-- ============================================================
-- 8. NULL DIMENSION KEYS IN ORDER ITEMS
-- ============================================================
-- Purpose: Identify unresolved dimension references.
-- Expected: Zero counts in the documented clean POC run.
-- The POC permits some null dimension references.

SELECT
    COUNT(*) AS total_items,
    COUNT_IF(customer_key IS NULL) AS null_customer_keys,
    COUNT_IF(product_key IS NULL) AS null_product_keys,
    COUNT_IF(seller_key IS NULL) AS null_seller_keys,
    COUNT_IF(category_key IS NULL) AS null_category_keys
FROM ecommerce_gold.fact_order_item;


-- ============================================================
-- 9. CUSTOMER REFERENTIAL INTEGRITY
-- ============================================================
-- Purpose: Find non-null customer keys missing from the dimension.
-- Expected: No rows returned.

SELECT
    f.order_id,
    f.customer_key
FROM ecommerce_gold.fact_order f
LEFT JOIN ecommerce_gold.dim_customer d
    ON f.customer_key = d.customer_key
WHERE f.customer_key IS NOT NULL
  AND d.customer_key IS NULL;


-- ============================================================
-- 10. PRODUCT REFERENTIAL INTEGRITY
-- ============================================================
-- Purpose: Find order items referencing missing products.
-- Expected: No rows returned.

SELECT
    f.order_id,
    f.order_item_id,
    f.product_key
FROM ecommerce_gold.fact_order_item f
LEFT JOIN ecommerce_gold.dim_product d
    ON f.product_key = d.product_key
WHERE f.product_key IS NOT NULL
  AND d.product_key IS NULL;


-- ============================================================
-- 11. SELLER REFERENTIAL INTEGRITY
-- ============================================================
-- Purpose: Find order items referencing missing sellers.
-- Expected: No rows returned.

SELECT
    f.order_id,
    f.order_item_id,
    f.seller_key
FROM ecommerce_gold.fact_order_item f
LEFT JOIN ecommerce_gold.dim_seller d
    ON f.seller_key = d.seller_key
WHERE f.seller_key IS NOT NULL
  AND d.seller_key IS NULL;


-- ============================================================
-- 12. SCD TYPE 2 CURRENT VERSION CHECK
-- ============================================================
-- Purpose: Every customer should have one current version.
-- Expected: No rows returned.

SELECT
    customer_id,
    COUNT_IF(is_current = true) AS current_versions
FROM ecommerce_gold.dim_customer
GROUP BY customer_id
HAVING COUNT_IF(is_current = true) <> 1;


-- ============================================================
-- 13. SCD TYPE 2 PRODUCT HISTORY
-- ============================================================
-- Purpose: Inspect products with multiple historical versions.
-- Expected: Products with tracked attribute changes.

SELECT
    product_id,
    COUNT(*) AS total_versions,
    COUNT_IF(is_current = true) AS current_versions
FROM ecommerce_gold.dim_product
GROUP BY product_id
HAVING COUNT(*) > 1
ORDER BY total_versions DESC;


-- ============================================================
-- 14. SCD TYPE 2 VALIDITY WINDOWS
-- ============================================================
-- Purpose: Detect invalid product version intervals.
-- Expected: No rows returned.

SELECT
    product_key,
    product_id,
    effective_from,
    effective_to,
    is_current
FROM ecommerce_gold.dim_product
WHERE effective_from IS NULL
   OR effective_to IS NULL
   OR effective_from >= effective_to;


-- ============================================================
-- 15. SCD TYPE 2 GAPS AND OVERLAPS
-- ============================================================
-- Purpose: Check that adjacent product versions are contiguous.
-- Expected: No rows returned.

WITH product_history AS (

    SELECT
        product_id,
        product_key,
        effective_from,
        effective_to,
        LAG(effective_to) OVER (
            PARTITION BY product_id
            ORDER BY effective_from, product_key
        ) AS previous_effective_to
    FROM ecommerce_gold.dim_product

)

SELECT
    product_id,
    product_key,
    previous_effective_to,
    effective_from,
    effective_to
FROM product_history
WHERE previous_effective_to IS NOT NULL
  AND previous_effective_to <> effective_from;


-- ============================================================
-- 16. MARKETING FUNNEL CONVERSION
-- ============================================================
-- Purpose: Validate lead conversion metrics.
-- Grain: One row per marketing lead.

SELECT
    COUNT(*) AS total_leads,
    COUNT_IF(is_converted = true) AS converted_leads,
    COUNT_IF(is_converted = false) AS non_converted_leads,
    ROUND(
        100.0 * COUNT_IF(is_converted = true)
        / NULLIF(COUNT(*), 0),
        2
    ) AS conversion_rate_pct
FROM ecommerce_gold.fact_marketing_funnel;


-- ============================================================
-- 17. DUPLICATE MARKETING LEADS
-- ============================================================
-- Purpose: Validate one row per lead in the funnel fact.
-- Expected: No rows returned.

SELECT
    mql_id,
    COUNT(*) AS record_count
FROM ecommerce_gold.fact_marketing_funnel
GROUP BY mql_id
HAVING COUNT(*) > 1;


-- ============================================================
-- 18. BRONZE-TO-SILVER ORDER DIFFERENCES
-- ============================================================
-- Purpose: Identify Bronze order IDs absent from Silver.
-- Investigate differences using CDC operations and quarantine data.
-- Deleted source records may legitimately be absent from Silver.

SELECT DISTINCT
    b.order_id
FROM ecommerce_bronze.orders b
LEFT JOIN silver.orders s
    ON b.order_id = s.order_id
WHERE s.order_id IS NULL
  AND b.order_id IS NOT NULL;


-- ============================================================
-- END OF VALIDATION QUERIES
-- ============================================================