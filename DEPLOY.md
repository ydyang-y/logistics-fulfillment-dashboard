# Streamlit Community Cloud 部署说明

本项目的Streamlit看板读取 `data/dashboard/` 下的四份Hive ADS导出CSV，因此公开部署时不需要开放Hadoop、Hive、Spark或Linux集群。

## 发布前应提交的文件

```text
dashboard/app.py
data/dashboard/ads_center_operation_ranking.csv
data/dashboard/ads_route_cost_analysis.csv
data/dashboard/ads_vehicle_abnormal_alert.csv
data/dashboard/ads_driver_risk_ranking.csv
requirements.txt
README.md
```

`.gitignore` 已排除原始业务模拟数据、Maven构建结果与本机缓存。

## GitHub

1. 在GitHub创建一个公开仓库，例如 `logistics-fulfillment-dashboard`。
2. 在项目根目录执行：

```powershell
git init
git add .
git commit -m "feat: add logistics fulfillment dashboard"
git branch -M main
git remote add origin https://github.com/你的用户名/logistics-fulfillment-dashboard.git
git push -u origin main
```

如果Git提示需要身份认证，按GitHub网页授权或使用Personal Access Token完成登录。

## Streamlit Community Cloud

1. 登录 `share.streamlit.io`，使用GitHub账号授权。
2. 点击 **Create app**。
3. 选择刚刚创建的仓库、`main` 分支。
4. Main file path 填写：`dashboard/app.py`。
5. 点击 **Deploy**。

部署成功后会获得一个HTTPS公开链接。任何人打开该链接都能查看看板。

## 更新看板数据

以后Hive ADS数据更新后，只需重新从DataGrip导出四份CSV，替换 `data/dashboard/` 内文件，再执行：

```powershell
git add data/dashboard
git commit -m "data: refresh dashboard exports"
git push
```

Streamlit Cloud会自动重新部署。
