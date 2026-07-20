# 第5阶段：Hive构建DWS与ADS

## 目的

Spark已把清洗结果写成Parquet DWD明细。Hive负责注册这些数据，并通过MapReduce生成面向业务分析的汇总表。

## 两个SQL文件的顺序

1. `02_register_dwd_tables.sql`：创建3张DWD外部表、发现月份分区并验证行数。
2. `03_build_dws_ads.sql`：创建4张DWS汇总表和4张ADS结果表。

## 结果表

| 表名 | 用途 |
| --- | --- |
| `ads_center_operation_ranking` | 配送中心经营排名 |
| `ads_route_cost_analysis` | 线路成本和履约分析 |
| `ads_vehicle_abnormal_alert` | 车辆风险预警清单 |
| `ads_driver_risk_ranking` | 司机风险排名 |
