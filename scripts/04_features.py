import getpass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

USER = getpass.getuser()
ROOT = f"/user/{USER}/cdr_project"
CLEAN, OUT = f"{ROOT}/clean", f"{ROOT}/features"
FIRST_WEEK, HIST_END, FUT_START, FUT_END = 22, 31, 32, 35
FUT_WEEKS = FUT_END - FUT_START + 1
DECLINE_THRESHOLDS = [0.2, 0.3, 0.5]
MAIN_DECLINE = 0.3

spark = SparkSession.builder.appName("cdr_04_features").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def title(text):
    print("\n" + "=" * 70 + f"\n{text}\n" + "=" * 70)


rev = (spark.read.parquet(f"{CLEAN}/rev")
       .select("msisdn", "week", "revenue", "is_filled", "first_week"))
crm = spark.read.parquet(f"{CLEAN}/crm")
dev = spark.read.parquet(f"{CLEAN}/device")

# ---------------- признаки: только недели 22-31 ----------------
hist = rev.filter(F.col("week") <= HIST_END).cache()
active = hist.filter("is_filled = 0")
p999 = active.approxQuantile("revenue", [0.999], 0.0001)[0]
med = active.groupBy("msisdn").agg(
    F.expr("percentile_approx(revenue, 0.5)").alias("rev_median_active"))

h = (hist.join(med, "msisdn", "left")
     .withColumn("is_active", 1 - F.col("is_filled"))
     .withColumn("is_outlier",
                 ((F.col("is_active") == 1) & (F.col("revenue") > p999)).cast("int"))
     .withColumn("is_spike",
                 ((F.col("is_active") == 1)
                  & (F.col("revenue") > 3 * F.col("rev_median_active"))).cast("int")))

feat = h.groupBy("msisdn").agg(
    F.min("first_week").alias("first_week"),
    F.count("*").alias("hist_weeks"),
    F.sum("is_active").alias("active_weeks"),
    F.sum("is_filled").alias("zero_weeks"),
    F.sum("revenue").alias("rev_sum"),
    F.avg("revenue").alias("rev_mean"),
    F.avg(F.when(F.col("is_active") == 1, F.col("revenue"))).alias("rev_mean_active"),
    F.first("rev_median_active", ignorenulls=True).alias("rev_median_active"),
    F.max("revenue").alias("rev_max"),
    F.min(F.when(F.col("is_active") == 1, F.col("revenue"))).alias("rev_min_active"),
    F.stddev("revenue").alias("rev_std"),
    F.avg(F.when(F.col("week") >= HIST_END - 3, F.col("revenue"))).alias("rev_mean_last4"),
    F.max(F.when(F.col("is_active") == 1, F.col("week"))).alias("last_active_week"),
    (F.covar_samp("week", "revenue") / F.var_samp("week")).alias("rev_trend"),
    F.sum("is_outlier").alias("n_outliers"),
    F.sum("is_spike").alias("n_spikes"),
).filter("active_weeks >= 1")

feat = (feat
        .withColumn("weeks_since_active", HIST_END - F.col("last_active_week"))
        .withColumn("is_new_in_window", (F.col("first_week") > FIRST_WEEK).cast("int"))
        .withColumn("rev_std", F.coalesce("rev_std", F.lit(0.0)))
        .withColumn("rev_trend", F.coalesce("rev_trend", F.lit(0.0)))
        .withColumn("rev_last4_ratio",
                    F.when(F.col("rev_mean") > 0, F.col("rev_mean_last4") / F.col("rev_mean")))
        .drop("last_active_week"))

# ---------------- целевые колонки: только недели 32-35 ----------------
tgt = (rev.filter(F.col("week") >= FUT_START)
       .groupBy("msisdn")
       .agg(F.sum("revenue").alias("target_rev_future"),
            F.sum(1 - F.col("is_filled")).alias("target_future_active_weeks")))

data = (feat.join(tgt, "msisdn", "left")
        .fillna(0, subset=["target_rev_future", "target_future_active_weeks"])
        .withColumn("target_change_ratio",
                    (F.col("target_rev_future") / FUT_WEEKS - F.col("rev_mean")) / F.col("rev_mean"))
        .withColumn(f"target_decline_{int(MAIN_DECLINE * 100)}",
                    (F.col("target_change_ratio") <= -MAIN_DECLINE).cast("int")))

# ---------------- профиль и устройства ----------------
crm_cols = (crm.select("msisdn", "gender", "year_of_birth", "yob_invalid", "mobile_type",
                       "system_status", "n_crm_records", "n_statuses", "ever_suspended",
                       "profile_conflict")
            .withColumn("has_crm", F.lit(1)))
dev_cols = (dev.select("msisdn", "n_devices", "n_brands", "changed_device", "has_smartphone",
                       "has_android", "has_ios", "only_feature_phone", "os_unknown",
                       "brands", "os_families")
            .withColumn("has_device", F.lit(1)))

data = (data.join(crm_cols, "msisdn", "left")
            .join(dev_cols, "msisdn", "left")
            .fillna(0, subset=["has_crm", "has_device"]))

target_cols = [c for c in data.columns if c.startswith("target_")]
data = data.select([c for c in data.columns if c not in target_cols] + target_cols).cache()

# ---------------- сохранение ----------------
data.write.mode("overwrite").parquet(f"{OUT}/features.parquet")
data.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{OUT}/features_csv")

# ---------------- статистика ----------------
title("1. Итоговая таблица")
n = data.count()
print(f"строк: {n:,} | уникальных msisdn: {data.select('msisdn').distinct().count():,}"
      f" | колонок: {len(data.columns)}")
print(f"порог выброса по истории (p99.9): {p999:.2f} USD")
data.printSchema()

title("2. Пропуски по колонкам")
nulls = data.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in data.columns]).collect()[0]
for c in data.columns:
    if nulls[c]:
        print(f"{c:28s} {nulls[c]:>8,}  ({nulls[c] / n:.1%})")

title("3. Покрытие источников")
data.select(F.avg("has_crm").alias("has_crm_share"),
            F.avg("has_device").alias("has_device_share")).show()

title("4. Целевые колонки")
data.select("target_rev_future", "target_change_ratio").describe().show()
data.select([F.avg((F.col("target_change_ratio") <= -t).cast("int")).alias(f"decline_{int(t * 100)}")
             for t in DECLINE_THRESHOLDS]).show()
data.groupBy("target_future_active_weeks").count().orderBy("target_future_active_weeks").show()
data.filter("has_crm = 1").select(F.avg("ever_suspended").alias("ever_suspended_share")).show()
print("corr(rev_mean, target_rev_future):",
      round(data.stat.corr("rev_mean", "target_rev_future"), 3))

spark.stop()
