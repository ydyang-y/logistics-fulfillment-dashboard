"""物流履约与运输成本分析Streamlit看板。

数据来源：从Hive ADS结果表导出的4份CSV。
运行前请将下列文件放入 data/dashboard/：
1. ads_center_operation_ranking.csv
2. ads_route_cost_analysis.csv
3. ads_vehicle_abnormal_alert.csv
4. ads_driver_risk_ranking.csv

运行方式：
    streamlit run dashboard/app.py
"""

from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


# 统一定位项目根目录和看板数据目录，避免从不同终端启动时路径失效。
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DASHBOARD_DIR = PROJECT_ROOT / "data" / "dashboard"

# DataGrip导出时若未勾选“Add column names”，CSV第一行会直接是数据。
# 这里保存每张ADS表应有的字段顺序，让看板能够自动兼容两种导出方式。
EXPECTED_COLUMNS = {
    "ads_center_operation_ranking.csv": [
        "center_id", "center_name", "city", "total_order_count", "on_time_rate",
        "cancel_rate", "cost_per_completed_order", "operation_score",
    ],
    "ads_route_cost_analysis.csv": [
        "route_id", "route_name", "center_id", "center_name", "total_order_count",
        "transport_cost", "cost_per_completed_order", "on_time_rate", "avg_cost_per_km",
        "avg_delivery_minutes",
    ],
    "ads_vehicle_abnormal_alert.csv": [
        "vehicle_id", "center_id", "vehicle_type", "fuel_per_100km", "idle_rate",
        "empty_rate", "speeding_count", "brake_count", "overdue_days", "risk_score",
    ],
    "ads_driver_risk_ranking.csv": [
        "driver_id", "center_id", "total_order_count", "on_time_rate",
        "avg_arrival_delay_minutes", "risk_score",
    ],
}


@st.cache_data
def load_csv(file_name: str) -> pd.DataFrame:
    """读取DataGrip导出的CSV，并兼容常见的UTF-8、UTF-8 BOM与GBK编码。"""
    path = DASHBOARD_DIR / file_name
    if not path.exists():
        st.error(f"缺少看板数据文件：{path}")
        st.info("请先按照 docs/06_阶段6_Streamlit看板说明.md 从DataGrip导出ADS表。")
        st.stop()

    expected_columns = EXPECTED_COLUMNS[file_name]
    for encoding in ("utf-8-sig", "utf-8", "gbk"):
        try:
            frame = pd.read_csv(path, encoding=encoding)
            # 有表头时字段名应与Hive ADS表一致，直接返回即可。
            if set(expected_columns).issubset(set(frame.columns)):
                return frame

            # 无表头时重新读取，并按Hive建表时的字段顺序补齐列名。
            frame_without_header = pd.read_csv(path, encoding=encoding, header=None)
            if len(frame_without_header.columns) == len(expected_columns):
                frame_without_header.columns = expected_columns
                return frame_without_header
            raise ValueError(f"{file_name} 的列数与预期不一致。")
        except UnicodeDecodeError:
            continue
    raise ValueError(f"无法识别文件编码：{path}")


def percent(value: float) -> str:
    """将小数比率格式化为百分比，用于界面指标展示。"""
    return f"{value * 100:.2f}%"


def main() -> None:
    st.set_page_config(page_title="物流履约分析看板", page_icon="🚚", layout="wide")
    st.title("物流履约与运输成本分析看板")
    st.caption("数据来源：HDFS → Hive ODS → Spark on YARN DWD → Hive DWS/ADS")

    # 四张ADS表由Hive生成，代表不同业务分析主题。
    centers = load_csv("ads_center_operation_ranking.csv")
    routes = load_csv("ads_route_cost_analysis.csv")
    vehicles = load_csv("ads_vehicle_abnormal_alert.csv")
    drivers = load_csv("ads_driver_risk_ranking.csv")

    # ---------- 顶部关键指标 ----------
    total_orders = int(centers["total_order_count"].sum())
    weighted_on_time_rate = (
        centers["on_time_rate"] * centers["total_order_count"]
    ).sum() / total_orders
    average_order_cost = (
        centers["cost_per_completed_order"] * centers["total_order_count"]
    ).sum() / total_orders
    high_risk_vehicle_count = int((vehicles["risk_score"] >= vehicles["risk_score"].quantile(0.9)).sum())

    metric1, metric2, metric3, metric4 = st.columns(4)
    metric1.metric("总订单量", f"{total_orders:,}")
    metric2.metric("整体准时率", percent(weighted_on_time_rate))
    metric3.metric("平均单均运输成本", f"{average_order_cost:.2f} 元")
    metric4.metric("重点预警车辆数", high_risk_vehicle_count)

    st.divider()

    # ---------- 配送中心经营分析 ----------
    st.subheader("配送中心经营表现")
    left_chart, right_chart = st.columns(2)

    with left_chart:
        # 经营得分越高，表示准时率、取消率和成本表现的综合结果越好。
        ranking = centers.sort_values("operation_score", ascending=True)
        fig = px.bar(
            ranking,
            x="operation_score",
            y="center_name",
            orientation="h",
            text="operation_score",
            labels={"operation_score": "经营得分", "center_name": "配送中心"},
            title="配送中心经营得分排名",
            color_discrete_sequence=["#2f6f89"],
        )
        fig.update_traces(texttemplate="%{text:.2f}", textposition="outside")
        fig.update_layout(yaxis_title=None, xaxis_title="经营得分")
        st.plotly_chart(fig, use_container_width=True)

    with right_chart:
        # 散点图帮助同时观察成本与准时率，右下角通常是需要关注的中心。
        fig = px.scatter(
            centers,
            x="cost_per_completed_order",
            y="on_time_rate",
            size="total_order_count",
            text="center_name",
            labels={
                "cost_per_completed_order": "单均运输成本（元）",
                "on_time_rate": "准时率",
                "total_order_count": "订单量",
            },
            title="成本与准时率关系",
            color_discrete_sequence=["#db7b3a"],
        )
        fig.update_traces(textposition="top center")
        fig.update_yaxes(tickformat=".0%")
        st.plotly_chart(fig, use_container_width=True)

    st.dataframe(
        centers.sort_values("operation_score", ascending=False),
        use_container_width=True,
        hide_index=True,
    )

    # ---------- 线路成本分析 ----------
    st.subheader("线路成本分析")
    selected_center = st.selectbox(
        "选择配送中心",
        options=["全部"] + sorted(routes["center_name"].dropna().unique().tolist()),
    )
    selected_routes = routes if selected_center == "全部" else routes[routes["center_name"] == selected_center]
    fig = px.bar(
        selected_routes.sort_values("avg_cost_per_km", ascending=False).head(15),
        x="route_name",
        y="avg_cost_per_km",
        color="on_time_rate",
        hover_data=["total_order_count", "cost_per_completed_order", "avg_delivery_minutes"],
        labels={
            "route_name": "线路",
            "avg_cost_per_km": "平均每公里成本（元）",
            "on_time_rate": "准时率",
        },
        title="平均每公里成本最高的15条线路",
        color_continuous_scale="RdYlGn",
    )
    fig.update_xaxes(tickangle=-35)
    fig.update_coloraxes(colorbar_tickformat=".0%")
    st.plotly_chart(fig, use_container_width=True)

    # ---------- 车辆与司机风险 ----------
    st.subheader("车辆与司机风险预警")
    vehicle_table, driver_table = st.columns(2)
    with vehicle_table:
        st.markdown("**Top 20 高风险车辆**")
        st.dataframe(
            vehicles.sort_values("risk_score", ascending=False).head(20),
            use_container_width=True,
            hide_index=True,
        )
    with driver_table:
        st.markdown("**Top 20 高风险司机**")
        st.dataframe(
            drivers.sort_values("risk_score", ascending=False).head(20),
            use_container_width=True,
            hide_index=True,
        )


if __name__ == "__main__":
    main()
