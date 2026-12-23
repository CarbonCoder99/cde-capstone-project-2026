-- Queries behind the business insights. Run in Snowsight as SYSADMIN (or the analyst role) after dbt run.
USE ROLE SYSADMIN; USE WAREHOUSE CDEBITE_WH; USE DATABASE CDEBITE;

-- 1. Headline profitability (delivered orders)
SELECT SUM(orders_delivered) AS delivered, ROUND(SUM(gmv_delivered),0) AS gmv,
       ROUND(SUM(commission_revenue),0) AS commission, ROUND(SUM(delivery_fee_revenue),0) AS delivery_fees,
       ROUND(SUM(promo_discounts),0) AS discounts, ROUND(SUM(courier_cost),0) AS courier_cost,
       ROUND(SUM(approved_refunds),0) AS refunds, ROUND(SUM(contribution_margin),0) AS margin,
       ROUND(SUM(contribution_margin)/NULLIF(SUM(orders_delivered),0),2) AS margin_per_order
FROM MARTS.MART_ORDER_PROFITABILITY_DAILY;

-- 2. Margin by city and cuisine
SELECT city, cuisine_type, SUM(orders_delivered) AS delivered,
       ROUND(SUM(contribution_margin),0) AS margin,
       ROUND(SUM(contribution_margin)/NULLIF(SUM(orders_delivered),0),2) AS margin_per_order
FROM MARTS.MART_ORDER_PROFITABILITY_DAILY GROUP BY 1,2 ORDER BY margin_per_order;

-- 3. Why deliveries are late
SELECT delay_driver, COUNT(*) AS orders, ROUND(AVG(total_delivery_minutes),1) AS avg_minutes
FROM MARTS.FCT_ORDERS WHERE is_delivered GROUP BY 1 ORDER BY 2 DESC;
SELECT is_peak_hour_order, COUNT_IF(is_delivered) AS delivered,
       ROUND(COUNT_IF(is_late)/NULLIF(COUNT_IF(is_delivered),0),3) AS late_rate
FROM MARTS.FCT_ORDERS GROUP BY 1;

-- 4. Shift coverage and courier idle cost
SELECT ROUND(COUNT_IF(has_shift_match)/COUNT_IF(is_delivered),3) AS delivered_with_shift_match
FROM MARTS.FCT_ORDERS WHERE is_delivered;
SELECT ROUND(SUM(total_pay),0) AS pay, ROUND(SUM(idle_cost),0) AS idle_cost,
       ROUND(SUM(delivery_minutes)/60/SUM(shift_hours),3) AS utilisation
FROM MARTS.FCT_COURIER_SHIFTS;

-- 5. Promotions
SELECT promo_code, orders_delivered, unique_users, users_acquired_with_promo,
       ROUND(repeat_user_rate,3) AS repeat_rate, ROUND(discount_given,0) AS discount,
       ROUND(margin_per_order,2) AS margin_per_order, orders_matching_campaign_rule
FROM MARTS.MART_PROMO_PERFORMANCE ORDER BY margin_per_order;

-- 6. Funnel and leakage
SELECT SUM(sessions) AS sessions, SUM(placed_order) AS ordered, SUM(orders_cancelled) AS cancelled,
       SUM(orders_with_failed_payment) AS had_failed_payment
FROM MARTS.MART_FUNNEL_DAILY;
SELECT order_status, COUNT(*) AS orders FROM MARTS.FCT_ORDERS GROUP BY 1 ORDER BY 2 DESC;

-- 7. Restaurants that cost us time
SELECT restaurant_name, city, cuisine_type, orders_delivered,
       ROUND(avg_prep_overrun_minutes,1) AS avg_overrun_min, ROUND(late_rate,3) AS late_rate
FROM MARTS.MART_RESTAURANT_PERFORMANCE WHERE orders_delivered >= 20
ORDER BY avg_overrun_min DESC LIMIT 10;

-- 8. Data cleaning impact (raw rows vs trusted rows)
SELECT 'gps_pings' AS entity, (SELECT COUNT(*) FROM RAW.S3_DRIVER_GPS_PINGS) AS raw_rows,
       (SELECT COUNT(*) FROM STAGING.STG_S3__DRIVER_GPS_PINGS) AS clean_rows
UNION ALL SELECT 'payment_attempts', (SELECT COUNT(*) FROM RAW.POSTGRES_PAYMENTS), (SELECT COUNT(*) FROM STAGING.STG_POSTGRES__PAYMENTS)
UNION ALL SELECT 'promo_orders_lowercase_fixed', (SELECT COUNT(*) FROM RAW.POSTGRES_ORDERS WHERE promo_code <> UPPER(promo_code)), 0;

-- 9. Do the courier shift times line up if the sheet is in another timezone? (offset 0 = as modelled)
WITH d AS (SELECT order_id, courier_id, picked_up_at FROM MARTS.FCT_ORDERS WHERE is_delivered AND courier_id IS NOT NULL),
shifts AS (SELECT courier_id, shift_start_at, shift_end_at FROM MARTS.FCT_COURIER_SHIFTS),
offsets AS (SELECT column1 AS hours_added FROM VALUES (-2),(-1),(0),(1),(2))
SELECT o.hours_added, COUNT(DISTINCT d.order_id) AS delivered,
       COUNT(DISTINCT IFF(s.courier_id IS NOT NULL, d.order_id, NULL)) AS matched
FROM d CROSS JOIN offsets o
LEFT JOIN shifts s ON s.courier_id = d.courier_id
 AND d.picked_up_at >= DATEADD('hour', o.hours_added, s.shift_start_at)
 AND d.picked_up_at <  DATEADD('hour', o.hours_added, s.shift_end_at)
GROUP BY 1 ORDER BY 1;

-- 10. Demand by local hour (why no peak hour was detected) and delivery-time distribution
SELECT hour_of_day, orders, ROUND(demand_ratio, 2) AS demand_ratio, is_peak_hour FROM INTERMEDIATE.INT_HOURLY_DEMAND ORDER BY 1;
SELECT ROUND(MEDIAN(total_delivery_minutes), 1) AS p50,
       ROUND(PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY total_delivery_minutes), 1) AS p75,
       ROUND(PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY total_delivery_minutes), 1) AS p90
FROM MARTS.FCT_ORDERS WHERE is_delivered;