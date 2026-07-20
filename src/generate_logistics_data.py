"""生成物流履约与运输成本分析项目的脱敏模拟原始数据。

本程序只模拟业务系统导出的原始 CSV，不负责正式清洗。后续会由 Spark on
YARN 从 HDFS 读取这些文件，完成去重、空值处理、指标衍生和维度关联。

使用方式：
    python src/generate_logistics_data.py --scale small
    python src/generate_logistics_data.py --scale medium
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd


# 使用固定随机种子，保证每次运行都能生成同样的数据，方便复现和面试讲解。
RNG = np.random.default_rng(20260719)
PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"


def build_dimensions() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """构造配送中心、车辆、司机和线路四张相对稳定的维度数据。"""
    center_names = [
        ("C01", "成都配送中心", "成都"),
        ("C02", "重庆配送中心", "重庆"),
        ("C03", "武汉配送中心", "武汉"),
        ("C04", "西安配送中心", "西安"),
        ("C05", "长沙配送中心", "长沙"),
        ("C06", "贵阳配送中心", "贵阳"),
    ]
    centers = pd.DataFrame(center_names, columns=["center_id", "center_name", "city"])
    centers["manager_name"] = ["张伟", "李敏", "王强", "赵琳", "刘洋", "陈静"]
    centers["open_date"] = pd.date_range("2020-03-01", periods=len(centers), freq="160D").strftime("%Y-%m-%d")

    # 每个配送中心固定配置40辆车，便于后续按中心、车型进行对比。
    vehicle_rows = []
    vehicle_type_config = {
        "轻型厢式车": (1500, 12.0),
        "中型厢式车": (4500, 18.5),
        "重型货车": (9000, 27.0),
    }
    for center_id in centers["center_id"]:
        for index in range(40):
            vehicle_type = RNG.choice(list(vehicle_type_config), p=[0.42, 0.43, 0.15])
            rated_load, fuel_baseline = vehicle_type_config[vehicle_type]
            vehicle_rows.append(
                {
                    "vehicle_id": f"V{len(vehicle_rows) + 1:04d}",
                    "center_id": center_id,
                    "vehicle_type": vehicle_type,
                    "purchase_date": str(pd.Timestamp("2019-01-01") + pd.Timedelta(days=int(RNG.integers(0, 2200)))),
                    "rated_load_kg": rated_load,
                    "fuel_baseline_l_per_100km": fuel_baseline,
                    "vehicle_status": "ACTIVE",
                }
            )
    vehicles = pd.DataFrame(vehicle_rows)

    # 每个中心配置50名司机；risk_factor 表示模拟中的驾驶风险倾向，后续不会直接给业务人员看。
    driver_rows = []
    for center_id in centers["center_id"]:
        for _ in range(50):
            driver_rows.append(
                {
                    "driver_id": f"D{len(driver_rows) + 1:04d}",
                    "center_id": center_id,
                    "hire_date": str(pd.Timestamp("2018-01-01") + pd.Timedelta(days=int(RNG.integers(0, 2600)))),
                    "license_level": RNG.choice(["C1", "B2", "A2"], p=[0.50, 0.35, 0.15]),
                    "driver_status": "ACTIVE",
                    "_risk_factor": RNG.gamma(shape=1.5, scale=0.55),
                }
            )
    drivers = pd.DataFrame(driver_rows)

    # 每个中心建立6条常用配送线路，距离和基准配送时长会用于后续判断订单是否准时。
    route_rows = []
    for center in centers.itertuples(index=False):
        for route_number in range(1, 7):
            distance = round(float(RNG.uniform(18, 240)), 1)
            route_rows.append(
                {
                    "route_id": f"R{len(route_rows) + 1:03d}",
                    "center_id": center.center_id,
                    "route_name": f"{center.city}-{route_number}号线路",
                    "distance_km": distance,
                    "planned_minutes": int(distance / RNG.uniform(32, 45) * 60 + RNG.integers(20, 50)),
                }
            )
    routes = pd.DataFrame(route_rows)
    return centers, vehicles, drivers, routes


def build_orders(
    centers: pd.DataFrame,
    vehicles: pd.DataFrame,
    drivers: pd.DataFrame,
    routes: pd.DataFrame,
    orders_per_day: int,
) -> pd.DataFrame:
    """按天生成订单，模拟准时、超时和取消三种业务状态。"""
    dates = pd.date_range("2025-01-01", "2025-06-30", freq="D")
    order_frames: list[pd.DataFrame] = []
    order_sequence = 1

    vehicle_by_center = {key: value for key, value in vehicles.groupby("center_id")}
    driver_by_center = {key: value for key, value in drivers.groupby("center_id")}
    route_by_center = {key: value for key, value in routes.groupby("center_id")}

    for operation_date in dates:
        # 配送中心订单量存在差异，避免所有中心的数据完全平均、缺少业务真实性。
        day_centers = RNG.choice(centers["center_id"].to_numpy(), size=orders_per_day, p=[0.21, 0.19, 0.17, 0.16, 0.15, 0.12])
        day_records = []
        for center_id in day_centers:
            center_vehicles = vehicle_by_center[center_id]
            center_drivers = driver_by_center[center_id]
            center_routes = route_by_center[center_id]
            route = center_routes.iloc[int(RNG.integers(0, len(center_routes)))]
            vehicle = center_vehicles.iloc[int(RNG.integers(0, len(center_vehicles)))]
            driver = center_drivers.iloc[int(RNG.integers(0, len(center_drivers)))]

            create_time = operation_date + pd.Timedelta(minutes=int(RNG.integers(7 * 60, 20 * 60)))
            planned_arrive = create_time + pd.Timedelta(minutes=int(route["planned_minutes"]))
            cancelled = RNG.random() < 0.025

            # 风险较高的司机更可能产生超时；不同中心也有少量运营差异。
            delay_minutes = RNG.normal(loc=-12 + driver["_risk_factor"] * 10, scale=28)
            if center_id == "C02":
                delay_minutes += 8
            actual_arrive = pd.NaT if cancelled else planned_arrive + pd.Timedelta(minutes=int(delay_minutes))
            status = "CANCELLED" if cancelled else "COMPLETED"

            distance = max(5, float(route["distance_km"]) * RNG.normal(1.0, 0.06))
            weight = float(np.clip(RNG.gamma(shape=2.0, scale=120), 20, vehicle["rated_load_kg"] * 0.85))
            cost = 0.0 if cancelled else max(15.0, distance * RNG.uniform(1.8, 3.2) + weight * 0.012)
            day_records.append(
                {
                    "order_id": f"O{order_sequence:09d}",
                    "center_id": center_id,
                    "vehicle_id": vehicle["vehicle_id"],
                    "driver_id": driver["driver_id"],
                    "route_id": route["route_id"],
                    "create_time": create_time,
                    "planned_arrive_time": planned_arrive,
                    "actual_arrive_time": actual_arrive,
                    "order_status": status,
                    "distance_km": round(distance, 2),
                    "order_weight_kg": round(weight, 2),
                    "transport_cost": round(cost, 2),
                }
            )
            order_sequence += 1
        order_frames.append(pd.DataFrame(day_records))
    return pd.concat(order_frames, ignore_index=True)


def build_vehicle_operations(vehicles: pd.DataFrame, drivers: pd.DataFrame) -> pd.DataFrame:
    """生成车辆日运营数据，保留少量高油耗、高怠速和不安全驾驶的情况。"""
    dates = pd.date_range("2025-01-01", "2025-06-30", freq="D")
    driver_risk = drivers.groupby("center_id")["_risk_factor"].mean().to_dict()
    rows = []
    for vehicle in vehicles.itertuples(index=False):
        # 每辆车有固定但不同的油耗偏差，模拟老旧或维护状态不佳车辆。
        vehicle_efficiency = RNG.normal(1.0, 0.07)
        for operation_date in dates:
            if RNG.random() < 0.09:
                continue  # 模拟车辆休息、保养或未出车的日期。
            run_hours = max(1.5, RNG.normal(7.6, 1.25))
            mileage = max(25, run_hours * RNG.normal(34, 5.5))
            idle_rate = float(np.clip(RNG.normal(0.16, 0.055), 0.03, 0.46))
            idle_hours = run_hours * idle_rate
            empty_rate = float(np.clip(RNG.normal(0.18, 0.07), 0.02, 0.50))
            fuel_l = mileage * vehicle.fuel_baseline_l_per_100km * vehicle_efficiency / 100 + idle_hours * 1.3
            center_risk = driver_risk[vehicle.center_id]
            rows.append(
                {
                    "operation_date": operation_date,
                    "vehicle_id": vehicle.vehicle_id,
                    "run_hours": round(run_hours, 2),
                    "mileage_km": round(mileage, 2),
                    "idle_hours": round(idle_hours, 2),
                    "fuel_l": round(fuel_l, 2),
                    "empty_mileage_km": round(mileage * empty_rate, 2),
                    "speeding_count": int(RNG.poisson(0.35 + center_risk * 0.25)),
                    "brake_count": int(RNG.poisson(0.55 + center_risk * 0.35)),
                }
            )
    return pd.DataFrame(rows)


def build_maintenance_records(vehicles: pd.DataFrame) -> pd.DataFrame:
    """生成维保记录，用于后续计算维保逾期和车辆风险。"""
    selected = vehicles.sample(n=420, replace=True, random_state=20260719).reset_index(drop=True)
    plan_dates = pd.to_datetime(RNG.choice(pd.date_range("2025-01-01", "2025-06-15"), len(selected)))
    actual_delay_days = np.maximum(0, RNG.normal(4, 9, len(selected)).astype(int))
    maintenance_types = RNG.choice(["ROUTINE", "TIRE", "ENGINE", "BRAKE"], len(selected), p=[0.56, 0.18, 0.14, 0.12])
    records = pd.DataFrame(
        {
            "maintenance_id": [f"M{i:06d}" for i in range(1, len(selected) + 1)],
            "vehicle_id": selected["vehicle_id"],
            "plan_date": plan_dates,
            "actual_date": plan_dates + pd.to_timedelta(actual_delay_days, unit="D"),
            "maintenance_type": maintenance_types,
            "maintenance_cost": RNG.gamma(shape=2.2, scale=780, size=len(selected)).round(2),
            "fault_type": RNG.choice(["NONE", "ENGINE", "TIRE", "BRAKE", "ELECTRICAL"], len(selected), p=[0.52, 0.16, 0.14, 0.10, 0.08]),
        }
    )
    return records


def write_csv(frame: pd.DataFrame, file_name: str) -> None:
    """统一使用UTF-8编码写入CSV，便于Linux、Hive和DataGrip读取。"""
    path = RAW_DIR / file_name
    frame.to_csv(path, index=False, encoding="utf-8")
    print(f"已生成 {file_name:<38} {len(frame):>10,} 行")


def main() -> None:
    parser = argparse.ArgumentParser(description="生成物流履约项目的模拟原始数据")
    parser.add_argument("--scale", choices=["small", "medium"], default="small", help="small约10万订单，medium约100万订单")
    args = parser.parse_args()
    orders_per_day = 600 if args.scale == "small" else 6000

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    centers, vehicles, drivers, routes = build_dimensions()
    orders = build_orders(centers, vehicles, drivers, routes, orders_per_day)
    operations = build_vehicle_operations(vehicles, drivers)
    maintenance = build_maintenance_records(vehicles)

    # 写入前删除仅用于模拟内部计算的司机风险字段，原始业务数据不应包含该隐藏标签。
    write_csv(centers, "distribution_centers.csv")
    write_csv(vehicles, "vehicles.csv")
    write_csv(drivers.drop(columns=["_risk_factor"]), "drivers.csv")
    write_csv(routes, "routes.csv")
    write_csv(orders, "delivery_orders.csv")
    write_csv(operations, "vehicle_daily_operations.csv")
    write_csv(maintenance, "maintenance_records.csv")
    print("\n第1阶段完成：原始CSV已写入 data/raw/。")


if __name__ == "__main__":
    main()
