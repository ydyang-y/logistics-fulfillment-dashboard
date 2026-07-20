package com.ydyang.logistics

import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.functions._

/**
 * 第4阶段：物流履约数仓DWD层ETL。
 *
 * 运行方式：通过 spark-submit --master yarn 提交到YARN，不在本地模式运行。
 *
 * 输入：HDFS ODS目录下的原始CSV。
 * 输出：HDFS DWD目录下的Parquet分区数据。
 *
 * 参数1：ODS根目录，默认 hdfs:///user/ydyang/logistics/ods
 * 参数2：DWD根目录，默认 hdfs:///user/ydyang/logistics/dwd
 */
object LogisticsDwdEtl {

  /** 读取CSV时统一使用header，所有字段先按字符串读取，再显式转换类型。 */
  private def readCsv(spark: SparkSession, path: String): DataFrame = {
    spark.read
      .option("header", "true")
      .option("encoding", "UTF-8")
      .csv(path)
  }

  def main(args: Array[String]): Unit = {
    val odsRoot = args.headOption.getOrElse("hdfs:///user/ydyang/logistics/ods")
    val dwdRoot = args.lift(1).getOrElse("hdfs:///user/ydyang/logistics/dwd")

    val spark = SparkSession.builder()
      .appName("logistics-fulfillment-dwd-etl")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // 防止误在IDEA local模式运行，确保作业确实提交给YARN调度。
    require(
      spark.sparkContext.master == "yarn",
      s"当前Spark master为 ${spark.sparkContext.master}，请用 spark-submit --master yarn 提交。"
    )

    // 读取ODS层维度和原始事实数据。
    val centers = readCsv(spark, s"$odsRoot/distribution_centers")
      .select(col("center_id"), col("center_name"), col("city"))

    val vehicles = readCsv(spark, s"$odsRoot/vehicles")
      .select(
        col("vehicle_id"),
        col("center_id").as("vehicle_center_id"),
        col("vehicle_type"),
        col("purchase_date").cast("date").as("purchase_date"),
        col("rated_load_kg").cast("double").as("rated_load_kg"),
        col("fuel_baseline_l_per_100km").cast("double").as("fuel_baseline_l_per_100km")
      )

    val drivers = readCsv(spark, s"$odsRoot/drivers")
      .select(
        col("driver_id"),
        col("center_id").as("driver_center_id"),
        col("hire_date").cast("date").as("hire_date"),
        col("license_level")
      )

    val routes = readCsv(spark, s"$odsRoot/routes")
      .select(
        col("route_id"),
        col("route_name"),
        col("distance_km").cast("double").as("route_distance_km"),
        col("planned_minutes").cast("int").as("route_planned_minutes")
      )

    // ---------- DWD 订单明细：清洗、关联维度并计算履约指标 ----------
    val rawOrders = readCsv(spark, s"$odsRoot/delivery_orders")
      .withColumn("create_time", to_timestamp(col("create_time"), "yyyy-MM-dd HH:mm:ss"))
      .withColumn("planned_arrive_time", to_timestamp(col("planned_arrive_time"), "yyyy-MM-dd HH:mm:ss"))
      .withColumn("actual_arrive_time", to_timestamp(col("actual_arrive_time"), "yyyy-MM-dd HH:mm:ss"))
      .withColumn("distance_km", col("distance_km").cast("double"))
      .withColumn("order_weight_kg", col("order_weight_kg").cast("double"))
      .withColumn("transport_cost", col("transport_cost").cast("double"))

    val dwdOrders = rawOrders
      // 同一订单编号保留一条，过滤缺少关键编号、距离或创建时间的异常记录。
      .dropDuplicates("order_id")
      .filter(col("order_id").isNotNull && col("center_id").isNotNull && col("create_time").isNotNull)
      .filter(col("distance_km") > 0 && col("order_weight_kg") > 0 && col("transport_cost") >= 0)
      .filter(col("order_status").isin("COMPLETED", "CANCELLED"))
      // 订单关联中心、车辆、司机和线路维度，补充便于分析的描述字段。
      .join(centers, Seq("center_id"), "left")
      .join(vehicles, Seq("vehicle_id"), "left")
      .join(drivers, Seq("driver_id"), "left")
      .join(routes, Seq("route_id"), "left")
      // COMPLETED订单才计算送达时长和准时标记；取消订单的这两个字段为空。
      .withColumn(
        "delivery_minutes",
        when(col("order_status") === "COMPLETED",
          (unix_timestamp(col("actual_arrive_time")) - unix_timestamp(col("create_time"))) / 60.0)
      )
      .withColumn(
        "arrival_delay_minutes",
        when(col("order_status") === "COMPLETED",
          (unix_timestamp(col("actual_arrive_time")) - unix_timestamp(col("planned_arrive_time"))) / 60.0)
      )
      .withColumn(
        "is_on_time",
        when(col("order_status") === "COMPLETED" && col("actual_arrive_time") <= col("planned_arrive_time"), 1)
          .when(col("order_status") === "COMPLETED", 0)
      )
      .withColumn("is_cancelled", when(col("order_status") === "CANCELLED", 1).otherwise(0))
      .withColumn("order_date", to_date(col("create_time")))
      .withColumn("month_id", date_format(col("create_time"), "yyyy-MM"))

    // 用Parquet和月份分区落地，供Hive后续创建外部DWD表。
    dwdOrders.write.mode(SaveMode.Overwrite).partitionBy("month_id")
      .parquet(s"$dwdRoot/dwd_delivery_order_detail")

    // ---------- DWD 车辆日运营明细：计算油耗、怠速和空驶指标 ----------
    val dwdOperations = readCsv(spark, s"$odsRoot/vehicle_daily_operations")
      .withColumn("operation_date", to_date(col("operation_date"), "yyyy-MM-dd"))
      .withColumn("run_hours", col("run_hours").cast("double"))
      .withColumn("mileage_km", col("mileage_km").cast("double"))
      .withColumn("idle_hours", col("idle_hours").cast("double"))
      .withColumn("fuel_l", col("fuel_l").cast("double"))
      .withColumn("empty_mileage_km", col("empty_mileage_km").cast("double"))
      .withColumn("speeding_count", col("speeding_count").cast("int"))
      .withColumn("brake_count", col("brake_count").cast("int"))
      .dropDuplicates("operation_date", "vehicle_id")
      .filter(col("operation_date").isNotNull && col("vehicle_id").isNotNull)
      .filter(col("run_hours") > 0 && col("mileage_km") > 0 && col("fuel_l") >= 0)
      .join(vehicles, Seq("vehicle_id"), "left")
      .withColumn("fuel_per_100km", round(col("fuel_l") / col("mileage_km") * 100, 2))
      .withColumn("idle_rate", round(col("idle_hours") / col("run_hours"), 4))
      .withColumn("empty_rate", round(col("empty_mileage_km") / col("mileage_km"), 4))
      .withColumn("month_id", date_format(col("operation_date"), "yyyy-MM"))

    dwdOperations.write.mode(SaveMode.Overwrite).partitionBy("month_id")
      .parquet(s"$dwdRoot/dwd_vehicle_operation_day")

    // ---------- DWD 维保明细：规范日期和费用，并计算维保逾期天数 ----------
    val dwdMaintenance = readCsv(spark, s"$odsRoot/maintenance_records")
      .withColumn("plan_date", to_date(col("plan_date"), "yyyy-MM-dd"))
      .withColumn("actual_date", to_date(col("actual_date"), "yyyy-MM-dd"))
      .withColumn("maintenance_cost", col("maintenance_cost").cast("double"))
      .dropDuplicates("maintenance_id")
      .filter(col("maintenance_id").isNotNull && col("vehicle_id").isNotNull)
      .filter(col("plan_date").isNotNull && col("actual_date").isNotNull && col("maintenance_cost") >= 0)
      .withColumn("overdue_days", greatest(datediff(col("actual_date"), col("plan_date")), lit(0)))
      .withColumn("month_id", date_format(col("plan_date"), "yyyy-MM"))

    dwdMaintenance.write.mode(SaveMode.Overwrite).partitionBy("month_id")
      .parquet(s"$dwdRoot/dwd_maintenance_detail")

    // 打印最终行数，便于在YARN Driver日志中验证ETL结果。
    println(s"DWD订单明细行数：${dwdOrders.count()}")
    println(s"DWD车辆日运营明细行数：${dwdOperations.count()}")
    println(s"DWD维保明细行数：${dwdMaintenance.count()}")

    spark.stop()
  }
}
