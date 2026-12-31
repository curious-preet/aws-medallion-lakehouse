-- ============================================================
-- AWS Medallion Lakehouse - Marketing Analytics
-- Engine: Amazon Athena
-- Source: Gold-layer Apache Iceberg tables
-- Run each query individually.
-- ============================================================


-- 1. EXECUTIVE MARKETING KPIs
-- Overall lead volume, conversions and time to conversion.

SELECT
    COUNT(*) AS total_qualified_leads,
    COUNT_IF(is_converted = true) AS converted_leads,
    COUNT_IF(is_converted = false) AS unconverted_leads,
    ROUND(
        100.0 * COUNT_IF(is_converted = true)
        / NULLIF(COUNT(*), 0),
        2
    ) AS conversion_rate_pct,
    ROUND(
        AVG(
            CASE WHEN is_converted THEN days_to_conversion END
        ),
        2
    ) AS avg_days_to_conversion
FROM ecommerce_gold.fact_marketing_funnel;


-- 2. MONTHLY LEAD ACQUISITION
-- Group leads by the month of first contact.
-- Converted leads are attributed to their acquisition month.

SELECT
    lead_date_key / 100 AS lead_month_yyyymm,
    COUNT(*) AS total_leads,
    COUNT_IF(is_converted = true) AS converted_leads,
    ROUND(
        100.0 * COUNT_IF(is_converted = true)
        / NULLIF(COUNT(*), 0),
        2
    ) AS conversion_rate_pct
FROM ecommerce_gold.fact_marketing_funnel
GROUP BY 1
ORDER BY lead_month_yyyymm;


-- 3. LEAD ACQUISITION BY ORIGIN
-- Compare acquisition channels by lead volume.

SELECT
    COALESCE(origin, 'unknown') AS lead_origin,
    COUNT(*) AS total_leads,
    COUNT_IF(is_converted = true) AS converted_leads,
    ROUND(
        100.0 * COUNT(*)
        / NULLIF(SUM(COUNT(*)) OVER (), 0),
        2
    ) AS share_of_leads_pct
FROM ecommerce_gold.fact_marketing_funnel
GROUP BY COALESCE(origin, 'unknown')
ORDER BY total_leads DESC;


-- 4. CONVERSION RATE BY ACQUISITION CHANNEL
-- Compare lead quality and conversion performance.

SELECT
    COALESCE(origin, 'unknown') AS lead_origin,
    COUNT(*) AS total_leads,
    COUNT_IF(is_converted = true) AS converted_leads,
    ROUND(
        100.0 * COUNT_IF(is_converted = true)
        / NULLIF(COUNT(*), 0),
        2
    ) AS conversion_rate_pct,
    ROUND(
        AVG(
            CASE WHEN is_converted THEN days_to_conversion END
        ),
        2
    ) AS avg_days_to_conversion
FROM ecommerce_gold.fact_marketing_funnel
GROUP BY COALESCE(origin, 'unknown')
ORDER BY conversion_rate_pct DESC;


-- 5. MONTHLY WON-DEAL TRENDS
-- Group converted leads by the month the deal was won.

SELECT
    won_date_key / 100 AS won_month_yyyymm,
    COUNT(*) AS deals_won,
    ROUND(AVG(days_to_conversion), 2) AS avg_days_to_conversion,
    ROUND(
        SUM(declared_monthly_revenue),
        2
    ) AS total_declared_monthly_revenue
FROM ecommerce_gold.fact_marketing_funnel
WHERE is_converted = true
  AND won_date_key IS NOT NULL
GROUP BY 1
ORDER BY won_month_yyyymm;


-- 6. BUSINESS SEGMENT PERFORMANCE
-- Analyze converted leads by business segment.

SELECT
    COALESCE(business_segment, 'unknown') AS business_segment,
    COUNT(*) AS deals_won,
    ROUND(
        AVG(declared_monthly_revenue),
        2
    ) AS avg_declared_monthly_revenue,
    ROUND(
        SUM(declared_monthly_revenue),
        2
    ) AS total_declared_monthly_revenue,
    ROUND(
        AVG(days_to_conversion),
        2
    ) AS avg_days_to_conversion
FROM ecommerce_gold.fact_marketing_funnel
WHERE is_converted = true
GROUP BY COALESCE(business_segment, 'unknown')
ORDER BY total_declared_monthly_revenue DESC;


-- 7. BUSINESS TYPE DISTRIBUTION
-- Compare business types among converted leads.

SELECT
    COALESCE(business_type, 'unknown') AS business_type,
    COUNT(*) AS deals_won,
    ROUND(
        AVG(declared_product_catalog_size),
        2
    ) AS avg_product_catalog_size,
    ROUND(
        AVG(declared_monthly_revenue),
        2
    ) AS avg_declared_monthly_revenue
FROM ecommerce_gold.fact_marketing_funnel
WHERE is_converted = true
GROUP BY COALESCE(business_type, 'unknown')
ORDER BY deals_won DESC;


-- 8. LEAD TYPE PERFORMANCE
-- Compare lead types among converted leads.

SELECT
    COALESCE(lead_type, 'unknown') AS lead_type,
    COUNT(*) AS deals_won,
    ROUND(
        AVG(days_to_conversion),
        2
    ) AS avg_days_to_conversion,
    ROUND(
        SUM(declared_monthly_revenue),
        2
    ) AS total_declared_monthly_revenue
FROM ecommerce_gold.fact_marketing_funnel
WHERE is_converted = true
GROUP BY COALESCE(lead_type, 'unknown')
ORDER BY deals_won DESC;


-- 9. LEAD BEHAVIOR PROFILE
-- Analyze behavioral profiles of converted leads.

SELECT
    COALESCE(
        lead_behaviour_profile,
        'unknown'
    ) AS lead_behaviour_profile,
    COUNT(*) AS deals_won,
    ROUND(
        AVG(days_to_conversion),
        2
    ) AS avg_days_to_conversion,
    ROUND(
        AVG(declared_monthly_revenue),
        2
    ) AS avg_declared_monthly_revenue
FROM ecommerce_gold.fact_marketing_funnel
WHERE is_converted = true
GROUP BY COALESCE(lead_behaviour_profile, 'unknown')
ORDER BY deals_won DESC;


-- 10. CONVERSION TIME DISTRIBUTION
-- Group converted leads by time from first contact to won date.

SELECT
    CASE
        WHEN days_to_conversion < 0 THEN 'Invalid date sequence'
        WHEN days_to_conversion <= 7 THEN '0-7 days'
        WHEN days_to_conversion <= 30 THEN '8-30 days'
        WHEN days_to_conversion <= 60 THEN '31-60 days'
        WHEN days_to_conversion <= 90 THEN '61-90 days'
        ELSE '91+ days'
    END AS conversion_time_bucket,
    COUNT(*) AS converted_leads,
    ROUND(
        100.0 * COUNT(*)
        / NULLIF(SUM(COUNT(*)) OVER (), 0),
        2
    ) AS percentage_of_converted_leads
FROM ecommerce_gold.fact_marketing_funnel
WHERE is_converted = true
  AND days_to_conversion IS NOT NULL
GROUP BY 1
ORDER BY MIN(days_to_conversion);


-- 11. MONTHLY DECLARED REVENUE BY ORIGIN
-- Compare acquisition channels by declared revenue profile.

SELECT
    won_date_key / 100 AS won_month_yyyymm,
    COALESCE(origin, 'unknown') AS lead_origin,
    COUNT(*) AS deals_won,
    ROUND(
        SUM(declared_monthly_revenue),
        2
    ) AS total_declared_monthly_revenue
FROM ecommerce_gold.fact_marketing_funnel
WHERE is_converted = true
  AND won_date_key IS NOT NULL
GROUP BY
    won_date_key / 100,
    COALESCE(origin, 'unknown')
ORDER BY
    won_month_yyyymm,
    total_declared_monthly_revenue DESC;


-- 12. LEAD LANDING PAGE PERFORMANCE
-- Identify landing pages with the highest lead volumes.

SELECT
    d.landing_page_id,
    COUNT(*) AS total_leads,
    COUNT_IF(f.is_converted = true) AS converted_leads,
    ROUND(
        100.0 * COUNT_IF(f.is_converted = true)
        / NULLIF(COUNT(*), 0),
        2
    ) AS conversion_rate_pct
FROM ecommerce_gold.fact_marketing_funnel f
JOIN ecommerce_gold.dim_lead d
    ON f.mql_key = d.mql_key
GROUP BY d.landing_page_id
ORDER BY total_leads DESC
LIMIT 20;


-- 13. TOP ACQUISITION CHANNELS BY CONVERSION VOLUME
-- Rank channels by the number of converted leads.

SELECT
    COALESCE(origin, 'unknown') AS lead_origin,
    COUNT_IF(is_converted = true) AS converted_leads,
    COUNT(*) AS total_leads,
    ROUND(
        100.0 * COUNT_IF(is_converted = true)
        / NULLIF(COUNT(*), 0),
        2
    ) AS conversion_rate_pct
FROM ecommerce_gold.fact_marketing_funnel
GROUP BY COALESCE(origin, 'unknown')
ORDER BY converted_leads DESC
LIMIT 10;


-- 14. DECLARED REVENUE BANDS
-- Illustrative segmentation of converted leads.

SELECT
    CASE
        WHEN declared_monthly_revenue < 0 THEN 'Invalid value'
        WHEN declared_monthly_revenue < 1000 THEN 'Below 1K'
        WHEN declared_monthly_revenue < 10000 THEN '1K to <10K'
        WHEN declared_monthly_revenue < 50000 THEN '10K to <50K'
        ELSE '50K or above'
    END AS revenue_band,
    COUNT(*) AS converted_leads,
    ROUND(
        SUM(declared_monthly_revenue),
        2
    ) AS total_declared_monthly_revenue
FROM ecommerce_gold.fact_marketing_funnel
WHERE is_converted = true
  AND declared_monthly_revenue IS NOT NULL
GROUP BY 1
ORDER BY MIN(declared_monthly_revenue);