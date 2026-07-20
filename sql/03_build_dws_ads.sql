-- ============================================================================
-- 第5阶段第二步：Hive on MapReduce生成DWS汇总层和ADS应用层。
--
-- DWS：按天、月等常用分析粒度聚合，减少后续查询对DWD明细的扫描。
-- ADS：直接给经营分析看板和风险预警使用的结果表。
-- ============================================================================

SET hive.execution.engine=mr;
USE logistics_dw;

-- --------------------------------------------------------------------------
-- DWS 1：配送中心日汇总。用于观察订单量、准时率、取消率和单均成本趋势。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS dws_center_day;
CREATE TABLE dws_center_day STORED AS PARQUET AS
SELECT
    order_date,
    center_id,
    MAX(center_name) AS center_name,
    MAX(city) AS city,
    COUNT(*) AS total_order_count,
    SUM(CASE WHEN order_status = 'COMPLETED' THEN 1 ELSE 0 END) AS completed_order_count,
    SUM(is_cancelled) AS cancelled_order_count,
    SUM(is_on_time) AS on_time_order_count,
    ROUND(SUM(is_on_time) / NULLIF(SUM(CASE WHEN order_status = 'COMPLETED' THEN 1 ELSE 0 END), 0), 4) AS on_time_rate,
    ROUND(SUM(is_cancelled) / COUNT(*), 4) AS cancel_rate,
    ROUND(SUM(transport_cost), 2) AS transport_cost,
    ROUND(SUM(transport_cost) / NULLIF(SUM(CASE WHEN order_status = 'COMPLETED' THEN 1 ELSE 0 END), 0), 2) AS cost_per_completed_order,
    ROUND(SUM(distance_km), 2) AS total_distance_km
FROM dwd_delivery_order_detail
GROUP BY order_date, center_id;

-- --------------------------------------------------------------------------
-- DWS 2：线路月汇总。用于比较不同线路的准时率和单位公里成本。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS dws_route_month;
CREATE TABLE dws_route_month STORED AS PARQUET AS
SELECT
    month_id,
    route_id,
    MAX(route_name) AS route_name,
    MAX(center_id) AS center_id,
    MAX(center_name) AS center_name,
    COUNT(*) AS total_order_count,
    SUM(CASE WHEN order_status = 'COMPLETED' THEN 1 ELSE 0 END) AS completed_order_count,
    ROUND(SUM(is_on_time) / NULLIF(SUM(CASE WHEN order_status = 'COMPLETED' THEN 1 ELSE 0 END), 0), 4) AS on_time_rate,
    ROUND(SUM(transport_cost), 2) AS transport_cost,
    ROUND(SUM(transport_cost) / NULLIF(SUM(distance_km), 0), 2) AS cost_per_km,
    ROUND(AVG(delivery_minutes), 2) AS avg_delivery_minutes
FROM dwd_delivery_order_detail
GROUP BY month_id, route_id;

-- --------------------------------------------------------------------------
-- DWS 3：车辆月汇总。用于车辆利用率、油耗、怠速和空驶表现分析。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS dws_vehicle_month;
CREATE TABLE dws_vehicle_month STORED AS PARQUET AS
SELECT
    month_id,
    vehicle_id,
    MAX(vehicle_center_id) AS center_id,
    MAX(vehicle_type) AS vehicle_type,
    SUM(run_hours) AS run_hours,
    ROUND(SUM(mileage_km), 2) AS mileage_km,
    ROUND(SUM(fuel_l), 2) AS fuel_l,
    ROUND(SUM(fuel_l) / NULLIF(SUM(mileage_km), 0) * 100, 2) AS fuel_per_100km,
    ROUND(SUM(idle_hours) / NULLIF(SUM(run_hours), 0), 4) AS idle_rate,
    ROUND(SUM(empty_mileage_km) / NULLIF(SUM(mileage_km), 0), 4) AS empty_rate,
    SUM(speeding_count) AS speeding_count,
    SUM(brake_count) AS brake_count
FROM dwd_vehicle_operation_day
GROUP BY month_id, vehicle_id;

-- --------------------------------------------------------------------------
-- DWS 4：司机月汇总。用于司机履约表现和风险分析。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS dws_driver_month;
CREATE TABLE dws_driver_month STORED AS PARQUET AS
SELECT
    month_id,
    driver_id,
    MAX(center_id) AS center_id,
    COUNT(*) AS total_order_count,
    SUM(CASE WHEN order_status = 'COMPLETED' THEN 1 ELSE 0 END) AS completed_order_count,
    ROUND(SUM(is_on_time) / NULLIF(SUM(CASE WHEN order_status = 'COMPLETED' THEN 1 ELSE 0 END), 0), 4) AS on_time_rate,
    ROUND(AVG(arrival_delay_minutes), 2) AS avg_arrival_delay_minutes,
    ROUND(SUM(transport_cost), 2) AS transport_cost
FROM dwd_delivery_order_detail
GROUP BY month_id, driver_id;

-- --------------------------------------------------------------------------
-- ADS 1：配送中心经营排名。综合准时率、取消率和成本水平形成经营得分。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS ads_center_operation_ranking;
CREATE TABLE ads_center_operation_ranking STORED AS PARQUET AS
SELECT
    center_id,
    center_name,
    city,
    total_order_count,
    ROUND(on_time_order_count / NULLIF(completed_order_count, 0), 4) AS on_time_rate,
    ROUND(cancelled_order_count / NULLIF(total_order_count, 0), 4) AS cancel_rate,
    ROUND(transport_cost / NULLIF(completed_order_count, 0), 2) AS cost_per_completed_order,
    ROUND(on_time_order_count / NULLIF(completed_order_count, 0) * 50
        + (1 - cancelled_order_count / NULLIF(total_order_count, 0)) * 30
        + (1 - cost_pct) * 20, 2) AS operation_score
FROM (
    SELECT base.*,
           PERCENT_RANK() OVER (ORDER BY cost_per_completed_order) AS cost_pct
    FROM (
        SELECT
            center_id,
            MAX(center_name) AS center_name,
            MAX(city) AS city,
            SUM(total_order_count) AS total_order_count,
            SUM(completed_order_count) AS completed_order_count,
            SUM(on_time_order_count) AS on_time_order_count,
            SUM(cancelled_order_count) AS cancelled_order_count,
            SUM(transport_cost) AS transport_cost,
            SUM(transport_cost) / NULLIF(SUM(completed_order_count), 0) AS cost_per_completed_order
        FROM dws_center_day
        GROUP BY center_id
    ) base
) ranked;

-- --------------------------------------------------------------------------
-- ADS 2：线路成本分析。方便定位成本高、准时率低的线路。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS ads_route_cost_analysis;
CREATE TABLE ads_route_cost_analysis STORED AS PARQUET AS
SELECT
    route_id,
    MAX(route_name) AS route_name,
    MAX(center_id) AS center_id,
    MAX(center_name) AS center_name,
    SUM(total_order_count) AS total_order_count,
    ROUND(SUM(transport_cost), 2) AS transport_cost,
    ROUND(SUM(transport_cost) / NULLIF(SUM(completed_order_count), 0), 2) AS cost_per_completed_order,
    ROUND(AVG(on_time_rate), 4) AS on_time_rate,
    ROUND(AVG(cost_per_km), 2) AS avg_cost_per_km,
    ROUND(AVG(avg_delivery_minutes), 2) AS avg_delivery_minutes
FROM dws_route_month
GROUP BY route_id;

-- --------------------------------------------------------------------------
-- ADS 3：车辆异常预警。油耗、怠速、空驶、超速、急刹、维保逾期共同形成风险分。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS ads_vehicle_abnormal_alert;
CREATE TABLE ads_vehicle_abnormal_alert STORED AS PARQUET AS
SELECT
    vehicle_id,
    center_id,
    vehicle_type,
    fuel_per_100km,
    idle_rate,
    empty_rate,
    speeding_count,
    brake_count,
    overdue_days,
    ROUND(fuel_pct * 25 + idle_pct * 20 + empty_pct * 15
        + speeding_pct * 15 + brake_pct * 10 + overdue_pct * 15, 2) AS risk_score
FROM (
    SELECT base.*,
           PERCENT_RANK() OVER (ORDER BY fuel_per_100km) AS fuel_pct,
           PERCENT_RANK() OVER (ORDER BY idle_rate) AS idle_pct,
           PERCENT_RANK() OVER (ORDER BY empty_rate) AS empty_pct,
           PERCENT_RANK() OVER (ORDER BY speeding_count) AS speeding_pct,
           PERCENT_RANK() OVER (ORDER BY brake_count) AS brake_pct,
           PERCENT_RANK() OVER (ORDER BY overdue_days) AS overdue_pct
    FROM (
        -- 先对车辆月表做全周期汇总，避免和多条维保记录关联后重复累计运营指标。
        SELECT v.vehicle_id,
               v.center_id,
               v.vehicle_type,
               v.fuel_per_100km,
               v.idle_rate,
               v.empty_rate,
               v.speeding_count,
               v.brake_count,
               COALESCE(m.overdue_days, 0) AS overdue_days
        FROM (
            SELECT
                vehicle_id,
                MAX(center_id) AS center_id,
                MAX(vehicle_type) AS vehicle_type,
                SUM(fuel_l) / NULLIF(SUM(mileage_km), 0) * 100 AS fuel_per_100km,
                SUM(idle_rate * run_hours) / NULLIF(SUM(run_hours), 0) AS idle_rate,
                AVG(empty_rate) AS empty_rate,
                SUM(speeding_count) AS speeding_count,
                SUM(brake_count) AS brake_count
            FROM dws_vehicle_month
            GROUP BY vehicle_id
        ) v
        LEFT JOIN (
            SELECT vehicle_id, MAX(overdue_days) AS overdue_days
            FROM dwd_maintenance_detail
            GROUP BY vehicle_id
        ) m ON v.vehicle_id = m.vehicle_id
    ) base
) scored;

-- --------------------------------------------------------------------------
-- ADS 4：司机风险排名。以超时率、平均延迟和订单量做基础分析。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS ads_driver_risk_ranking;
CREATE TABLE ads_driver_risk_ranking STORED AS PARQUET AS
SELECT
    driver_id,
    center_id,
    total_order_count,
    ROUND(on_time_rate, 4) AS on_time_rate,
    ROUND(avg_arrival_delay_minutes, 2) AS avg_arrival_delay_minutes,
    ROUND((1 - on_time_rate) * 70 + delay_pct * 30, 2) AS risk_score
FROM (
    SELECT base.*,
           PERCENT_RANK() OVER (ORDER BY avg_arrival_delay_minutes) AS delay_pct
    FROM (
        SELECT
            driver_id,
            MAX(center_id) AS center_id,
            SUM(total_order_count) AS total_order_count,
            SUM(on_time_rate * completed_order_count) / NULLIF(SUM(completed_order_count), 0) AS on_time_rate,
            SUM(avg_arrival_delay_minutes * completed_order_count) / NULLIF(SUM(completed_order_count), 0) AS avg_arrival_delay_minutes
        FROM dws_driver_month
        GROUP BY driver_id
    ) base
) ranked;

-- 最终验证：展示每类ADS结果的前10条。
SELECT * FROM ads_center_operation_ranking ORDER BY operation_score DESC LIMIT 10;
SELECT * FROM ads_route_cost_analysis ORDER BY avg_cost_per_km DESC LIMIT 10;
SELECT * FROM ads_vehicle_abnormal_alert ORDER BY risk_score DESC LIMIT 10;
SELECT * FROM ads_driver_risk_ranking ORDER BY risk_score DESC LIMIT 10;
