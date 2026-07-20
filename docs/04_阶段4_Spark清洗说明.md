# 第4阶段：Spark on YARN生成DWD明细层

## 目的

原始CSV可以追溯，但字段均为原始字符串，不能直接支持稳定的指标分析。本阶段由Spark完成清洗、类型转换、维度关联和指标计算，并将结果写为分区Parquet。

## 输入与输出

| 类型 | HDFS路径 |
| --- | --- |
| 输入ODS | `/user/ydyang/logistics/ods` |
| 输出订单DWD | `/user/ydyang/logistics/dwd/dwd_delivery_order_detail` |
| 输出运营DWD | `/user/ydyang/logistics/dwd/dwd_vehicle_operation_day` |
| 输出维保DWD | `/user/ydyang/logistics/dwd/dwd_maintenance_detail` |

## 清洗逻辑

### 订单明细

- 按订单编号去重。
- 过滤缺少订单号、配送中心、创建时间，以及距离、重量不合理的记录。
- 将时间、距离、重量、成本从字符串转换为正确类型。
- 关联配送中心、车辆、司机和线路维度。
- 计算配送时长、到达延迟分钟数、是否准时、是否取消和月份分区。

### 车辆日运营

- 按“运营日期+车辆编号”去重。
- 过滤运行时长、行驶里程不合理的记录。
- 关联车型和车辆归属中心。
- 计算百公里油耗、怠速率、空驶率和月份分区。

### 维保明细

- 按维保编号去重。
- 规范日期和维保费用。
- 计算实际维保晚于计划维保的逾期天数。
