-- ============================================================================
-- 第6阶段：DataGrip分析SQL。
--
-- 使用方法：在DataGrip连接HiveServer2后，选择 logistics_dw 数据库，
-- 选中任意一段SQL，按 Ctrl+Enter 执行。
-- 本文件只查询ADS结果表，不会修改集群中的数据。
-- ============================================================================

USE logistics_dw;

-- 1. 配送中心经营排名：综合准时率、取消率和成本水平。
SELECT
    center_name AS `配送中心`,
    city AS `城市`,
    total_order_count AS `订单量`,
    ROUND(on_time_rate * 100, 2) AS `准时率(%)`,
    ROUND(cancel_rate * 100, 2) AS `取消率(%)`,
    cost_per_completed_order AS `单均运输成本`,
    operation_score AS `经营得分`
FROM ads_center_operation_ranking
ORDER BY operation_score DESC;

-- 2. 线路成本分析：优先关注单公里成本高、准时率低的线路。
SELECT
    route_name AS `线路`,
    center_name AS `配送中心`,
    total_order_count AS `订单量`,
    ROUND(on_time_rate * 100, 2) AS `准时率(%)`,
    avg_cost_per_km AS `平均每公里成本`,
    cost_per_completed_order AS `单均运输成本`,
    avg_delivery_minutes AS `平均配送分钟`
FROM ads_route_cost_analysis
ORDER BY avg_cost_per_km DESC
LIMIT 15;

-- 3. 车辆风险预警：风险分越高，越值得优先检查油耗、怠速、空驶和维保。
SELECT
    vehicle_id AS `车辆`,
    center_id AS `配送中心编号`,
    vehicle_type AS `车型`,
    ROUND(fuel_per_100km, 2) AS `百公里油耗`,
    ROUND(idle_rate * 100, 2) AS `怠速率(%)`,
    ROUND(empty_rate * 100, 2) AS `空驶率(%)`,
    speeding_count AS `超速次数`,
    brake_count AS `急刹次数`,
    overdue_days AS `维保逾期天数`,
    risk_score AS `风险分`
FROM ads_vehicle_abnormal_alert
ORDER BY risk_score DESC
LIMIT 20;

-- 4. 司机风险排名：用于定位超时率和平均延迟较高的司机。
SELECT
    driver_id AS `司机`,
    center_id AS `配送中心编号`,
    total_order_count AS `订单量`,
    ROUND(on_time_rate * 100, 2) AS `准时率(%)`,
    avg_arrival_delay_minutes AS `平均延迟分钟`,
    risk_score AS `风险分`
FROM ads_driver_risk_ranking
ORDER BY risk_score DESC
LIMIT 20;
