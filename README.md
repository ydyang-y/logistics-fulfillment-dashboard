# 物流履约与运输成本分析数仓

这是一个用于求职展示的脱敏模拟项目。它复现多配送中心物流企业的订单履约、车辆运营、司机行为与维保分析场景，不使用任何真实公司数据。

## 项目目标

通过 Hadoop、Hive、Spark on YARN 和 Python 建立离线数仓，回答以下业务问题：

1. 哪些配送中心的准时率低、单位订单成本高？
2. 哪些线路的履约表现或运输成本异常？
3. 哪些车辆存在高油耗、高怠速或维保逾期风险？
4. 哪些司机的配送超时和不安全驾驶行为更多？

## 分阶段实施

1. `阶段1`：Python 生成原始模拟数据，并检查数据质量。
2. `阶段2`：使用 Xftp 将项目上传到 Linux master，再用 HDFS 命令上传到 ODS。
3. `阶段3`：Hive 创建 ODS 和维度表。
4. `阶段4`：Spark on YARN 清洗订单和车辆运营数据，生成 DWD Parquet 明细层。
5. `阶段5`：Hive on MapReduce 生成 DWS 与 ADS 指标表。
6. `阶段6`：DataGrip 查询 Hive 结果，Streamlit 展示本地经营看板。

## 当前阶段输出

`data/raw/` 下会生成六类 CSV 原始数据：配送中心、车辆、司机、线路、配送订单、车辆日运营和维保记录。

## 运行第1阶段

```powershell
python src/generate_logistics_data.py --scale small
```

`small` 约生成 10 万订单，适合先学习和验证；后续上传集群时使用 `medium`，约生成 100 万订单：

```powershell
python src/generate_logistics_data.py --scale medium
```

## 公开部署Streamlit看板

看板读取的是Hive ADS导出的模拟汇总CSV，不需要将Hadoop集群开放到公网。部署步骤见 [DEPLOY.md](DEPLOY.md)。
