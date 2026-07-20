-- ============================================================================
-- 第3阶段：Hive ODS 原始数据层建表脚本
--
-- 作用：为HDFS中的原始CSV定义表结构，使其可以通过Hive SQL查询。
-- 注意：ODS层尽量保持原始数据形态，因此大部分字段先使用STRING保存；
--       日期转换、数值校验、去重和指标计算将在后续Spark DWD阶段完成。
-- ============================================================================

-- 明确使用MapReduce作为Hive执行引擎，适配当前学习集群。
SET hive.execution.engine=mr;

-- 创建项目独立数据库，避免与已有练习表混在一起。
CREATE DATABASE IF NOT EXISTS logistics_dw
COMMENT '物流履约与运输成本分析数仓';

USE logistics_dw;

-- --------------------------------------------------------------------------
-- 1. 配送中心原始表：一行表示一个配送中心。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS ods_distribution_centers;
CREATE EXTERNAL TABLE ods_distribution_centers (
    center_id STRING COMMENT '配送中心编号',
    center_name STRING COMMENT '配送中心名称',
    city STRING COMMENT '所在城市',
    manager_name STRING COMMENT '负责人姓名',
    open_date STRING COMMENT '开业日期，原始字符串'
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/ydyang/logistics/ods/distribution_centers'
TBLPROPERTIES ('skip.header.line.count'='1');

-- --------------------------------------------------------------------------
-- 2. 车辆原始表：一行表示一辆车。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS ods_vehicles;
CREATE EXTERNAL TABLE ods_vehicles (
    vehicle_id STRING COMMENT '车辆编号',
    center_id STRING COMMENT '所属配送中心编号',
    vehicle_type STRING COMMENT '车型',
    purchase_date STRING COMMENT '购置日期',
    rated_load_kg STRING COMMENT '额定载重，原始字符串',
    fuel_baseline_l_per_100km STRING COMMENT '车型基准百公里油耗，原始字符串',
    vehicle_status STRING COMMENT '车辆状态'
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/ydyang/logistics/ods/vehicles'
TBLPROPERTIES ('skip.header.line.count'='1');

-- --------------------------------------------------------------------------
-- 3. 司机原始表：一行表示一名司机。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS ods_drivers;
CREATE EXTERNAL TABLE ods_drivers (
    driver_id STRING COMMENT '司机编号',
    center_id STRING COMMENT '所属配送中心编号',
    hire_date STRING COMMENT '入职日期',
    license_level STRING COMMENT '驾照等级',
    driver_status STRING COMMENT '司机状态'
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/ydyang/logistics/ods/drivers'
TBLPROPERTIES ('skip.header.line.count'='1');

-- --------------------------------------------------------------------------
-- 4. 线路原始表：一行表示一条配送线路。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS ods_routes;
CREATE EXTERNAL TABLE ods_routes (
    route_id STRING COMMENT '线路编号',
    center_id STRING COMMENT '所属配送中心编号',
    route_name STRING COMMENT '线路名称',
    distance_km STRING COMMENT '线路基准距离，原始字符串',
    planned_minutes STRING COMMENT '计划配送分钟数，原始字符串'
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/ydyang/logistics/ods/routes'
TBLPROPERTIES ('skip.header.line.count'='1');

-- --------------------------------------------------------------------------
-- 5. 订单原始表：一行表示一笔配送订单，是后续最主要的事实表来源。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS ods_delivery_orders;
CREATE EXTERNAL TABLE ods_delivery_orders (
    order_id STRING COMMENT '订单编号',
    center_id STRING COMMENT '配送中心编号',
    vehicle_id STRING COMMENT '配送车辆编号',
    driver_id STRING COMMENT '配送司机编号',
    route_id STRING COMMENT '配送线路编号',
    create_time STRING COMMENT '创建时间，原始字符串',
    planned_arrive_time STRING COMMENT '计划送达时间，原始字符串',
    actual_arrive_time STRING COMMENT '实际送达时间，取消订单可为空',
    order_status STRING COMMENT '订单状态：COMPLETED或CANCELLED',
    distance_km STRING COMMENT '配送距离，原始字符串',
    order_weight_kg STRING COMMENT '订单重量，原始字符串',
    transport_cost STRING COMMENT '运输成本，原始字符串'
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/ydyang/logistics/ods/delivery_orders'
TBLPROPERTIES ('skip.header.line.count'='1');

-- --------------------------------------------------------------------------
-- 6. 车辆日运营原始表：一行表示一辆车一天的运营表现。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS ods_vehicle_daily_operations;
CREATE EXTERNAL TABLE ods_vehicle_daily_operations (
    operation_date STRING COMMENT '运营日期',
    vehicle_id STRING COMMENT '车辆编号',
    run_hours STRING COMMENT '运行时长，原始字符串',
    mileage_km STRING COMMENT '行驶里程，原始字符串',
    idle_hours STRING COMMENT '怠速时长，原始字符串',
    fuel_l STRING COMMENT '燃油消耗，原始字符串',
    empty_mileage_km STRING COMMENT '空驶里程，原始字符串',
    speeding_count STRING COMMENT '超速次数，原始字符串',
    brake_count STRING COMMENT '急刹次数，原始字符串'
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/ydyang/logistics/ods/vehicle_daily_operations'
TBLPROPERTIES ('skip.header.line.count'='1');

-- --------------------------------------------------------------------------
-- 7. 维保原始表：一行表示一次车辆维保或故障处理记录。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS ods_maintenance_records;
CREATE EXTERNAL TABLE ods_maintenance_records (
    maintenance_id STRING COMMENT '维保记录编号',
    vehicle_id STRING COMMENT '车辆编号',
    plan_date STRING COMMENT '计划维保日期',
    actual_date STRING COMMENT '实际维保日期',
    maintenance_type STRING COMMENT '维保类型',
    maintenance_cost STRING COMMENT '维保费用，原始字符串',
    fault_type STRING COMMENT '故障类型'
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/ydyang/logistics/ods/maintenance_records'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 建表后快速验证每张表的数据量。订单表应约为108600行。
SELECT 'ods_distribution_centers' AS table_name, COUNT(*) AS row_count FROM ods_distribution_centers
UNION ALL
SELECT 'ods_vehicles', COUNT(*) FROM ods_vehicles
UNION ALL
SELECT 'ods_drivers', COUNT(*) FROM ods_drivers
UNION ALL
SELECT 'ods_routes', COUNT(*) FROM ods_routes
UNION ALL
SELECT 'ods_delivery_orders', COUNT(*) FROM ods_delivery_orders
UNION ALL
SELECT 'ods_vehicle_daily_operations', COUNT(*) FROM ods_vehicle_daily_operations
UNION ALL
SELECT 'ods_maintenance_records', COUNT(*) FROM ods_maintenance_records;
