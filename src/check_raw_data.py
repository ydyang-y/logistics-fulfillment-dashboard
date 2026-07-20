"""检查第1阶段生成的物流原始CSV是否满足后续入仓条件。

这个程序只做质量检查，不会修改任何数据。正式的数据清洗由后续 Spark on
YARN 程序完成。通过该检查后，CSV才适合用Xftp上传到Linux并写入HDFS ODS。
"""

from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"


def read_csv(file_name: str) -> pd.DataFrame:
    """读取指定CSV，并在文件缺失时给出可理解的提示。"""
    path = RAW_DIR / file_name
    if not path.exists():
        raise FileNotFoundError(f"找不到 {path}，请先运行 generate_logistics_data.py")
    return pd.read_csv(path)


def main() -> None:
    centers = read_csv("distribution_centers.csv")
    vehicles = read_csv("vehicles.csv")
    drivers = read_csv("drivers.csv")
    routes = read_csv("routes.csv")
    orders = read_csv("delivery_orders.csv")
    operations = read_csv("vehicle_daily_operations.csv")
    maintenance = read_csv("maintenance_records.csv")

    print("===== 原始数据规模 =====")
    for name, frame in [
        ("配送中心", centers), ("车辆", vehicles), ("司机", drivers), ("线路", routes),
        ("配送订单", orders), ("车辆日运营", operations), ("维保记录", maintenance),
    ]:
        print(f"{name:<8}：{len(frame):,} 行")

    print("\n===== 订单状态分布 =====")
    print(orders["order_status"].value_counts().to_string())

    # 取消订单没有实际送达时间属于正常业务现象；完成订单缺失实际送达时间才是不合格数据。
    completed_missing_arrive = orders.loc[
        (orders["order_status"] == "COMPLETED") & orders["actual_arrive_time"].isna()
    ]
    duplicated_order_ids = orders["order_id"].duplicated().sum()
    invalid_distance = (orders["distance_km"] <= 0).sum()
    invalid_mileage = (operations["mileage_km"] <= 0).sum()

    print("\n===== 入仓前质量检查 =====")
    print(f"完成订单缺少实际送达时间：{len(completed_missing_arrive)}")
    print(f"重复订单编号：{duplicated_order_ids}")
    print(f"非正配送距离：{invalid_distance}")
    print(f"非正车辆里程：{invalid_mileage}")

    if any([len(completed_missing_arrive), duplicated_order_ids, invalid_distance, invalid_mileage]):
        raise ValueError("原始数据检查未通过，请不要上传到HDFS。")
    print("\n检查通过：可以进入第2阶段，用Xftp上传项目到Linux master。")


if __name__ == "__main__":
    main()
