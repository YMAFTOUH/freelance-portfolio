-- BI-facing views on top of the published gold tables (analytics database, schema gold).
-- Idempotent: executed at the end of every DAG run.

CREATE OR REPLACE VIEW gold.v_top_pickup_zones AS
SELECT trip_month, pickup_rank, community_area_name, side, trips, share_of_trips_pct,
       total_revenue, avg_trip_total, avg_trip_minutes
FROM gold.pickup_zones
WHERE pickup_rank <= 10;

CREATE OR REPLACE VIEW gold.v_monthly_summary AS
SELECT trip_month,
       SUM(trips)                                             AS trips,
       SUM(total_revenue)                                     AS total_revenue,
       ROUND((SUM(total_revenue) / NULLIF(SUM(trips), 0))::numeric, 2) AS avg_trip_total,
       ROUND((SUM(avg_trip_minutes * trips) / NULLIF(SUM(trips), 0))::numeric, 2) AS avg_trip_minutes,
       ROUND((100.0 * SUM(total_tips) / NULLIF(SUM(total_fares), 0))::numeric, 2) AS tip_rate_pct,
       COUNT(*)                                               AS days
FROM gold.daily_kpis
GROUP BY trip_month;

CREATE OR REPLACE VIEW gold.v_revenue_by_day AS
SELECT trip_date, trips, total_revenue, avg_trip_total, avg_trip_minutes, median_trip_minutes,
       ROUND((AVG(total_revenue) OVER (ORDER BY trip_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW))::numeric, 2)
           AS revenue_7d_moving_avg
FROM gold.daily_kpis;
