import json
import os
import platform
import statistics
import time
import psutil
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from common import ROOT

DATA_PATH = str(ROOT / "data/raw/hour.csv")
OUT_JSON = ROOT / "reports/lab1/e1_parallel_results.json"

def run_workload(master_cfg: str, runs: int = 3):
    spark = (
        SparkSession.builder
        .master(master_cfg)
        .appName(f"Lab1-E1-{master_cfg}")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        # Warm-up (khởi động JVM và cache metadata)
        df_warm = spark.read.csv(DATA_PATH, header=True, inferSchema=True).repartition(8)
        df_warm.count()

        times = []
        partitions = 0
        for _ in range(runs):
            t0 = time.perf_counter()
            df = spark.read.csv(DATA_PATH, header=True, inferSchema=True).repartition(8)
            partitions = df.rdd.getNumPartitions()

            # Workload cố định: lọc, tạo biến mới, nhóm và tính toán tổng hợp
            res = (
                df.filter(F.col("cnt") > 0)
                .withColumn("temp_hum_idx", F.col("temp") * F.col("hum") / (F.col("windspeed") + 0.1))
                .groupBy("season", "yr", "mnth", "hr", "workingday", "weathersit")
                .agg(
                    F.count("*").alias("n"),
                    F.avg("cnt").alias("avg_cnt"),
                    F.stddev("cnt").alias("std_cnt"),
                    F.max("temp_hum_idx").alias("max_idx")
                )
                .orderBy(F.desc("avg_cnt"))
            )
            res.collect()  # Ép Spark thực thi toàn bộ DAG
            t1 = time.perf_counter()
            times.append(round(t1 - t0, 4))

        return {
            "master": master_cfg,
            "runs_sec": times,
            "median_sec": round(statistics.median(times), 4),
            "partitions": partitions
        }
    finally:
        spark.stop()

if __name__ == "__main__":
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    sys_info = {
        "os": platform.platform(),
        "cpu_physical_cores": psutil.cpu_count(logical=False),
        "cpu_logical_threads": psutil.cpu_count(logical=True),
        "ram_total_gb": round(psutil.virtual_memory().total / (1024**3), 2)
    }

    res_1 = run_workload("local[1]", runs=3)
    res_2 = run_workload("local[2]", runs=3)

    speedup = round(res_1["median_sec"] / res_2["median_sec"], 2) if res_2["median_sec"] > 0 else 0
    output = {
        "system_specs": sys_info,
        "results": [res_1, res_2],
        "speedup_factor": speedup
    }

    with open(OUT_JSON, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2, ensure_ascii=False)

    print(json.dumps(output, indent=2, ensure_ascii=False))
