# 第6阶段：DataGrip导出ADS结果并运行Streamlit看板

## 第一步：从DataGrip导出4张ADS表

在DataGrip左侧的 `logistics_dw` 数据库中，依次找到以下表：

```text
ads_center_operation_ranking
ads_route_cost_analysis
ads_vehicle_abnormal_alert
ads_driver_risk_ranking
```

每张表按以下方式导出：

1. 右键表名，选择 **Jump to Query Console** 或执行 `SELECT * FROM 表名`。
2. 在查询结果表格区域右键，选择 **Export Data** → **CSV**。
3. 编码选择 `UTF-8`，勾选 `Add column names`。
4. 分别保存为下列文件名：

```text
D:\工作\物流履约分析项目\data\dashboard\ads_center_operation_ranking.csv
D:\工作\物流履约分析项目\data\dashboard\ads_route_cost_analysis.csv
D:\工作\物流履约分析项目\data\dashboard\ads_vehicle_abnormal_alert.csv
D:\工作\物流履约分析项目\data\dashboard\ads_driver_risk_ranking.csv
```

文件名必须保持一致，因为Streamlit程序会按这些名称读取。

## 第二步：安装看板依赖

在PyCharm终端执行：

```powershell
D:\anaconda\python.exe -m pip install -r requirements.txt
```

## 第三步：启动看板

在项目根目录执行：

```powershell
D:\anaconda\python.exe -m streamlit run dashboard\app.py
```

终端会显示本地地址，通常是：

```text
http://localhost:8501
```

在浏览器打开该地址即可查看交互式看板。
