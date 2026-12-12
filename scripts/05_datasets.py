import getpass

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

USER = getpass.getuser()
ROOT = f"/user/{USER}/cdr_project"
CLEAN, FEAT, OUT = f"{ROOT}/clean", f"{ROOT}/features", f"{ROOT}/datasets"
INJECT_PER_10000 = 100

spark = SparkSession.builder.appName("cdr_05_datasets").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def title(text):
    print("\n" + "=" * 70 + f"\n{text}\n" + "=" * 70)


def save(df, name, csv=True):
    df.write.mode("overwrite").parquet(f"{OUT}/{name}.parquet")
    if csv:
        df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{OUT}/{name}_csv")
    n = spark.read.parquet(f"{OUT}/{name}.parquet").count()
    print(f"[{name}] строк: {n:,} | колонок: {len(df.columns)} | csv: {csv}")


crm = spark.read.parquet(f"{CLEAN}/crm")
dev = spark.read.parquet(f"{CLEAN}/device")
rev = spark.read.parquet(f"{CLEAN}/rev")

title("1. subscriber_features")
save(spark.read.parquet(f"{FEAT}/features.parquet"), "1_subscriber_features")

title("2. weekly_revenue_panel")
w = Window.partitionBy("msisdn").orderBy("week")
panel = (rev.select("msisdn", "week", "revenue", "is_filled", "first_week")
         .withColumn("weeks_since_start", F.col("week") - F.col("first_week")))
for k in range(1, 5):
    panel = panel.withColumn(f"lag_{k}", F.lag("revenue", k).over(w))
panel = (panel
         .withColumn("roll_mean_4", F.avg("revenue").over(w.rowsBetween(-4, -1)))
         .withColumn("roll_std_4", F.stddev("revenue").over(w.rowsBetween(-4, -1)))
         .withColumn("cum_mean_prev", F.avg("revenue").over(w.rowsBetween(Window.unboundedPreceding, -1)))
         .withColumn("target_next_week", F.lead("revenue", 1).over(w))
         .withColumn("target_next_is_filled", F.lead("is_filled", 1).over(w)))
save(panel, "2_weekly_revenue_panel")

title("3. weekly_revenue_anomalies")
pick = F.abs(F.hash("msisdn", "week")) % 10000
kind = F.abs(F.hash("msisdn", "week", F.lit("type"))) % 3
u = (F.abs(F.hash("msisdn", "week", F.lit("factor"))) % 1000) / 1000.0
anom = (rev.filter("is_filled = 0")
        .select("msisdn", "week", F.col("revenue").alias("revenue_original"),
                "outlier_global", "spike_local")
        .withColumn("is_injected", (pick < INJECT_PER_10000).cast("int"))
        .withColumn("injection_type",
                    F.when(F.col("is_injected") == 0, "none")
                     .when(kind == 0, "spike_strong")
                     .when(kind == 1, "spike_moderate")
                     .otherwise("dip"))
        .withColumn("factor",
                    F.when(F.col("injection_type") == "spike_strong", 3 + 3 * u)
                     .when(F.col("injection_type") == "spike_moderate", 1.5 + 0.5 * u)
                     .when(F.col("injection_type") == "dip", 0.05 + 0.15 * u)
                     .otherwise(1.0))
        .withColumn("revenue", F.col("revenue_original") * F.col("factor"))
        .drop("factor"))
save(anom, "3_weekly_revenue_anomalies")
anom.groupBy("injection_type").count().orderBy("injection_type").show()

title("4. profiles")
rev_sum = (rev.filter("is_filled = 0").groupBy("msisdn")
           .agg(F.count("*").alias("rev_active_weeks"),
                F.avg("revenue").alias("rev_mean_active"),
                F.stddev("revenue").alias("rev_std_active"))
           .withColumn("has_rev", F.lit(1)))
conflict_cols = [c for c in ["gender_conflict", "yob_conflict"] if c in crm.columns]
prof = (crm.select("msisdn", "gender", "year_of_birth", "yob_invalid", "mobile_type",
                   "system_status", "n_crm_records", "n_statuses", "ever_suspended",
                   "profile_conflict", *conflict_cols)
        .join(dev.withColumn("has_device", F.lit(1)), "msisdn", "left")
        .join(rev_sum, "msisdn", "left")
        .fillna(0, subset=["has_device", "has_rev"])
        .withColumn("gender_label",
                    F.when(F.col("gender").isin("Male", "Female"), F.col("gender")))
        .withColumn("gender_known", F.col("gender_label").isNotNull().cast("int"))
        .cache())
save(prof, "4_profiles_full", csv=False)
save(prof.filter("has_device = 1"), "4_profiles_with_device")
print("раздельные флаги противоречий:", conflict_cols or "НЕТ (перезапустите 03_clean)")
(prof.groupBy("has_device", "gender_known").count()
     .orderBy("has_device", "gender_known").show())
prof.select(F.sum("profile_conflict").alias("profile_conflict"),
            *[F.sum(c).alias(c) for c in conflict_cols]).show()

spark.stop()
