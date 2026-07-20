-- ============================================================================
-- 第5阶段第一步：注册Spark生成的DWD Parquet数据。
--
-- Spark已经把清洗结果写入HDFS；本脚本只创建Hive外部表元数据，
-- 不移动、不复制Parquet文件。MSCK REPAIR用于发现month_id分区。
-- ============================================================================

SET hive.execution.engine=mr;
USE logistics_dw;

-- --------------------------------------------------------------------------
-- 1. 订单DWD：包含订单、中心、车辆、司机、线路维度和履约衍生指标。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS dwd_delivery_order_detail;
CREATE EXTERNAL TABLE dwd_delivery_order_detail (
    order_id STRING COMMENT '订单编号',
    center_id STRING COMMENT '配送中心编号',
    vehicle_id STRING COMMENT '车辆编号',
    driver_id STRING COMMENT '司机编号',
    route_id STRING COMMENT '线路编号',
    create_time TIMESTAMP COMMENT '订单创建时间',
    planned_arrive_time TIMESTAMP COMMENT '计划送达时间',
    actual_arrive_time TIMESTAMP COMMENT '实际送达时间',
    order_status STRING COMMENT '订单状态',
    distance_km DOUBLE COMMENT '配送距离',
    order_weight_kg DOUBLE COMMENT '订单重量',
    transport_cost DOUBLE COMMENT '运输成本',
    center_name STRING COMMENT '配送中心名称',
    city STRING COMMENT '城市',
    vehicle_center_id STRING COMMENT '车辆所属中心',
    vehicle_type STRING COMMENT '车型',
    purchase_date DATE COMMENT '购车日期',
    rated_load_kg DOUBLE COMMENT '额定载重',
    fuel_baseline_l_per_100km DOUBLE COMMENT '车型基准油耗',
    driver_center_id STRING COMMENT '司机所属中心',
    hire_date DATE COMMENT '司机入职日期',
    license_level STRING COMMENT '驾照等级',
    route_name STRING COMMENT '线路名称',
    route_distance_km DOUBLE COMMENT '线路基准距离',
    route_planned_minutes INT COMMENT '线路计划分钟数',
    delivery_minutes DOUBLE COMMENT '订单配送时长',
    arrival_delay_minutes DOUBLE COMMENT '相对计划到达延迟分钟数',
    is_on_time INT COMMENT '完成订单是否准时：1是，0否',
    is_cancelled INT COMMENT '是否取消：1是，0否',
    order_date DATE COMMENT '订单日期'
)
PARTITIONED BY (month_id STRING COMMENT '月份分区，yyyy-MM')
STORED AS PARQUET
LOCATION '/user/ydyang/logistics/dwd/dwd_delivery_order_detail';

-- --------------------------------------------------------------------------
-- 2. 车辆日运营DWD：包含车辆运营明细和油耗、怠速、空驶等指标。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS dwd_vehicle_operation_day;
CREATE EXTERNAL TABLE dwd_vehicle_operation_day (
    operation_date DATE COMMENT '运营日期',
    vehicle_id STRING COMMENT '车辆编号',
    run_hours DOUBLE COMMENT '运行时长',
    mileage_km DOUBLE COMMENT '行驶里程',
    idle_hours DOUBLE COMMENT '怠速时长',
    fuel_l DOUBLE COMMENT '燃油消耗',
    empty_mileage_km DOUBLE COMMENT '空驶里程',
    speeding_count INT COMMENT '超速次数',
    brake_count INT COMMENT '急刹次数',
    vehicle_center_id STRING COMMENT '车辆所属中心',
    vehicle_type STRING COMMENT '车型',
    purchase_date DATE COMMENT '购车日期',
    rated_load_kg DOUBLE COMMENT '额定载重',
    fuel_baseline_l_per_100km DOUBLE COMMENT '车型基准油耗',
    fuel_per_100km DOUBLE COMMENT '百公里油耗',
    idle_rate DOUBLE COMMENT '怠速率',
    empty_rate DOUBLE COMMENT '空驶率'
)
PARTITIONED BY (month_id STRING COMMENT '月份分区，yyyy-MM')
STORED AS PARQUET
LOCATION '/user/ydyang/logistics/dwd/dwd_vehicle_operation_day';

-- --------------------------------------------------------------------------
-- 3. 维保DWD：规范后的维保日期、成本和逾期天数。
-- --------------------------------------------------------------------------
DROP TABLE IF EXISTS dwd_maintenance_detail;
CREATE EXTERNAL TABLE dwd_maintenance_detail (
    maintenance_id STRING COMMENT '维保编号',
    vehicle_id STRING COMMENT '车辆编号',
    plan_date DATE COMMENT '计划维保日期',
    actual_date DATE COMMENT '实际维保日期',
    maintenance_type STRING COMMENT '维保类型',
    maintenance_cost DOUBLE COMMENT '维保费用',
    fault_type STRING COMMENT '故障类型',
    overdue_days INT COMMENT '维保逾期天数'
)
PARTITIONED BY (month_id STRING COMMENT '月份分区，yyyy-MM')
STORED AS PARQUET
LOCATION '/user/ydyang/logistics/dwd/dwd_maintenance_detail';

-- 发现Spark写出的month_id=yyyy-MM目录，并将其注册为Hive分区。
MSCK REPAIR TABLE dwd_delivery_order_detail;
MSCK REPAIR TABLE dwd_vehicle_operation_day;
MSCK REPAIR TABLE dwd_maintenance_detail;

-- 验证DWD表行数，结果应与Spark Driver日志一致。
SELECT 'dwd_delivery_order_detail' AS table_name, COUNT(*) AS row_count FROM dwd_delivery_order_detail
UNION ALL
SELECT 'dwd_vehicle_operation_day', COUNT(*) FROM dwd_vehicle_operation_day
UNION ALL
SELECT 'dwd_maintenance_detail', COUNT(*) FROM dwd_maintenance_detail;
