import getpass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

USER = getpass.getuser()
OUT = f"/user/{USER}/cdr_project/datasets"

spark = SparkSession.builder.appName("cdr_06_inspect").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def title(text):
    print("\n" + "=" * 70 + f"\n{text}\n" + "=" * 70)


def overview(df, name):
    n = df.count()
    print(f"{name}: строк {n:,} | колонок {len(df.columns)} | уникальных msisdn {df.select('msisdn').distinct().count():,}")
    print("колонки:", ", ".join(df.columns))
    return n


d1 = spark.read.parquet(f"{OUT}/1_subscriber_features.parquet")
d2 = spark.read.parquet(f"{OUT}/2_weekly_revenue_panel.parquet")
d3 = spark.read.parquet(f"{OUT}/3_weekly_revenue_anomalies.parquet")
d4 = spark.read.parquet(f"{OUT}/4_profiles_full.parquet")
d4d = spark.read.parquet(f"{OUT}/4_profiles_with_device.parquet")

title("1. subscriber_features")
overview(d1, "d1")
rev_cols = [c for c in d1.columns if c.startswith("rev_") or c in ("active_weeks", "zero_weeks", "hist_weeks")]
print("пропуски в признаках выручки:",
      d1.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in rev_cols]).first().asDict())
d1.select(F.avg("target_decline_30").alias("decline_30_share"),
          F.avg("target_rev_future").alias("rev_future_mean"),
          F.avg("has_crm").alias("has_crm"), F.avg("has_device").alias("has_device")).show()
d1.select("msisdn", "rev_mean", "rev_trend", "active_weeks", "gender", "has_device",
          "target_rev_future", "target_decline_30").show(3, truncate=False)

title("2. weekly_revenue_panel")
overview(d2, "d2")
d2.groupBy("week").agg(F.count("*").alias("rows"),
                       F.sum(F.col("target_next_week").isNull().cast("int")).alias("target_null")
                       ).orderBy("week").show(20)
prev = d2.select("msisdn", (F.col("week") + 1).alias("week"), F.col("revenue").alias("rev_prev"))
nxt = d2.select("msisdn", (F.col("week") - 1).alias("week"), F.col("revenue").alias("rev_next"))
chk = d2.join(prev, ["msisdn", "week"], "left").join(nxt, ["msisdn", "week"], "left")
print("lag_1 != выручка прошлой недели:",
      chk.filter(~F.col("lag_1").eqNullSafe(F.col("rev_prev"))).count())
print("target_next_week != выручка следующей недели:",
      chk.filter(~F.col("target_next_week").eqNullSafe(F.col("rev_next"))).count())
one = d2.select("msisdn").limit(1)
(d2.join(one, "msisdn").orderBy("week")
   .select("week", "revenue", "is_filled", "lag_1", "lag_2", "roll_mean_4", "target_next_week")
   .show(14))

title("3. weekly_revenue_anomalies")
overview(d3, "d3")
(d3.withColumn("ratio", F.col("revenue") / F.col("revenue_original"))
   .groupBy("injection_type")
   .agg(F.count("*").alias("rows"), F.min("ratio").alias("ratio_min"), F.max("ratio").alias("ratio_max"))
   .orderBy("injection_type").show())
print("доля is_injected:", round(d3.agg(F.avg("is_injected")).first()[0], 4))

title("4. profiles")
overview(d4, "d4 full")
overview(d4d, "d4 with_device")
d4.groupBy("has_device", "gender_known").count().orderBy("has_device", "gender_known").show()
d4.groupBy("gender_label").count().orderBy(F.desc("count")).show()
d4.select(F.sum("profile_conflict").alias("profile_conflict"),
          F.sum("gender_conflict").alias("gender_conflict"),
          F.sum("yob_conflict").alias("yob_conflict"),
          F.sum("has_rev").alias("has_rev")).show()
d4d.select("msisdn", "gender_label", "year_of_birth", "n_devices", "has_smartphone",
           "brands", "rev_mean_active").show(3, truncate=False)

spark.stop()
