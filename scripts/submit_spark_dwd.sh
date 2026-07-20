#!/usr/bin/env bash
# ============================================================================
# 第4阶段：将物流DWD清洗任务提交到YARN。
#
# 使用前提：
# 1. Windows已通过IDEA/Maven编译JAR，并用Xftp上传到target目录。
# 2. HDFS ODS目录已经存在。
# 3. Linux的Spark安装路径正确。
# ============================================================================

set -euo pipefail

# 按实际安装目录修改。若SPARK_HOME已在环境变量中，保留其值。
SPARK_HOME="${SPARK_HOME:-/opt/module/spark}"
SPARK_SUBMIT="${SPARK_HOME}/bin/spark-submit"
PROJECT_DIR="${PROJECT_DIR:-/home/ydyang/logistics-analysis}"
JAR_FILE="${PROJECT_DIR}/target/logistics-fulfillment-analysis-1.0.0.jar"
ODS_ROOT="hdfs:///user/ydyang/logistics/ods"
DWD_ROOT="hdfs:///user/ydyang/logistics/dwd"
MAIN_CLASS="com.ydyang.logistics.LogisticsDwdEtl"

# 提交前进行基本检查，避免因路径错误浪费YARN资源。
if [[ ! -x "${SPARK_SUBMIT}" ]]; then
  echo "找不到 spark-submit：${SPARK_SUBMIT}"
  echo "请确认实际Spark路径后，例如：SPARK_HOME=/opt/module/spark-3.5.8 ./scripts/submit_spark_dwd.sh"
  exit 1
fi

if [[ ! -f "${JAR_FILE}" ]]; then
  echo "找不到JAR：${JAR_FILE}"
  echo "请先在Windows IDEA中执行 Maven package，并通过Xftp上传 target/logistics-fulfillment-analysis-1.0.0.jar。"
  exit 1
fi

# 清理旧DWD结果，保证本次运行的输出与当前ODS数据一致。
/opt/module/hadoop/bin/hdfs dfs -rm -r -f /user/ydyang/logistics/dwd || true

# --master yarn：由YARN调度Executor。
# --deploy-mode client：Driver运行在当前master终端，方便学习阶段查看日志。
"${SPARK_SUBMIT}" \
  --class "${MAIN_CLASS}" \
  --master yarn \
  --deploy-mode client \
  --num-executors 2 \
  --executor-cores 1 \
  --executor-memory 1g \
  --driver-memory 1g \
  "${JAR_FILE}" \
  "${ODS_ROOT}" \
  "${DWD_ROOT}"
