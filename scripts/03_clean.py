import getpass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

USER = getpass.getuser()
ROOT = f"/user/{USER}/cdr_project"
RAW, CLEAN = f"{ROOT}/raw", f"{ROOT}/clean"
LAST_WEEK = 35
YOB_MIN, YOB_MAX = 1930, 2010
SMARTPHONE_OS = ["Android", "iOS", "Windows phone", "Windows Mobile", "Blackberry OS",
                 "Tizen", "BADA", "MEEGO", "Firefox OS", "Series60", "BELLE", "Symbian OS"]

spark = SparkSession.builder.appName("cdr_03_clean").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

report = []


def log(table, rule, affected, action):
    report.append((table, rule, int(affected), action))
    print(f"[{table}] {rule}: {affected:,} -> {action}")


def read(name):
    return spark.read.csv(f"{RAW}/{name}", header=True, inferSchema=False)


# ============================== CRM ==============================
crm_raw = read("crm")
n_raw = crm_raw.count()
crm = crm_raw.dropDuplicates().cache()
n_dedup = crm.count()
log("crm", "полные дубли строк", n_raw - n_dedup, "удалены")
log("crm", "value_segment одинаковый у всех (Tier_3)", n_dedup, "колонка удалена")

g = F.upper(F.regexp_replace(F.coalesce(F.col("gender"), F.lit("")), "[^A-Za-z]", ""))
crm = crm.withColumn(
    "gender_clean",
    F.when(g.isin("MALE", "M"), "Male")
     .when(g.isin("FEMALE", "F", "FE"), "Female")
     .otherwise("Unknown"))
log("crm", "gender: нестандартное написание",
    crm.filter((F.col("gender_clean") != "Unknown")
               & (F.col("gender") != F.col("gender_clean"))).count(),
    "приведено к Male/Female")
log("crm", "gender: пусто / неизвестно / мусор",
    crm.filter(F.col("gender_clean") == "Unknown").count(), "Unknown")

yob = F.col("year_of_birth").cast("int")
crm = (crm.withColumn("yob_raw", yob)
          .withColumn("yob_out", (yob < YOB_MIN) | (yob > YOB_MAX))
          .withColumn("yob_clean",
                      F.when(F.col("yob_out"), F.lit(None).cast("int"))
                       .otherwise(F.col("yob_raw"))))
log("crm", "year_of_birth пустой", crm.filter(F.col("yob_raw").isNull()).count(), "null")
log("crm", f"year_of_birth вне {YOB_MIN}-{YOB_MAX}",
    crm.filter(F.col("yob_out")).count(), "null + флаг yob_invalid")

crm_s = crm.groupBy("msisdn").agg(
    F.count("*").alias("n_crm_records"),
    F.collect_set(F.when(F.col("gender_clean") != "Unknown", F.col("gender_clean"))).alias("genders"),
    F.collect_set("yob_clean").alias("yobs"),
    F.max((F.col("gender_clean") == "Unknown").cast("int")).alias("gender_gap"),
    F.max(F.col("yob_clean").isNull().cast("int")).alias("yob_gap"),
    F.max(F.col("yob_out").cast("int")).alias("yob_invalid"),
    F.countDistinct("system_status").alias("n_statuses"),
    F.max((F.col("system_status") == "SUSPEND").cast("int")).alias("ever_suspended"),
    F.collect_set("system_status").alias("statuses"),
    F.collect_set("mobile_type").alias("mobile_types"),
)
crm_s = (crm_s
    .withColumn("gender_conflict", (F.size("genders") > 1).cast("int"))
    .withColumn("yob_conflict", (F.size("yobs") > 1).cast("int"))
    .withColumn("profile_conflict", F.greatest("gender_conflict", "yob_conflict"))
    .withColumn("gender", F.when(F.size("genders") == 1, F.col("genders")[0]).otherwise("Unknown"))
    .withColumn("year_of_birth", F.when(F.size("yobs") == 1, F.col("yobs")[0]))
    .withColumn("system_status",
                F.when(F.col("n_statuses") == 1, F.col("statuses")[0]).otherwise("MULTIPLE"))
    .withColumn("mobile_type",
                F.when(F.size("mobile_types") == 1, F.col("mobile_types")[0]).otherwise("Mixed"))
    .withColumn("yob_invalid", F.coalesce("yob_invalid", F.lit(0)))
    .cache())

multi = crm_s.filter("n_crm_records > 1")
log("crm", "msisdn с несколькими записями", multi.count(), "сведены в одну строку")
log("crm", "неполные дубли: пол восстановлен из другой записи",
    multi.filter((F.col("gender_gap") == 1) & (F.col("gender") != "Unknown")).count(), "восстановлено")
log("crm", "неполные дубли: год рождения восстановлен из другой записи",
    multi.filter((F.col("yob_gap") == 1) & F.col("year_of_birth").isNotNull()).count(), "восстановлено")
log("crm", "противоречие по полу", crm_s.filter("gender_conflict = 1").count(),
    "Unknown + флаг profile_conflict")
log("crm", "противоречие по году рождения", crm_s.filter("yob_conflict = 1").count(),
    "null + флаг profile_conflict")
log("crm", "несколько разных статусов", crm_s.filter("n_statuses > 1").count(),
    "MULTIPLE + n_statuses, ever_suspended")
log("crm", "несколько типов тарифа", crm_s.filter(F.col("mobile_type") == "Mixed").count(), "Mixed")

crm_s = crm_s.drop("genders", "yobs", "statuses", "mobile_types", "gender_gap", "yob_gap",
                   )
crm_s.write.mode("overwrite").parquet(f"{CLEAN}/crm")

# ============================== DEVICE ==============================
dev_raw = read("device")
n_dev_raw = dev_raw.count()
dev = dev_raw.dropDuplicates()
log("device", "полные дубли строк", n_dev_raw - dev.count(), "удалены")

dev = (dev.withColumn("brand", F.upper(F.trim("brand_name")))
          .withColumn("os_name", F.trim("os_name"))
          .withColumn("os_vendor", F.trim("os_vendor"))
          .cache())
log("device", "brand и model пустые (неизвестный TAC)",
    dev.filter(F.col("brand").isNull()).count(), "brand = UNKNOWN")
log("device", "os_name пустой, вендор известен",
    dev.filter(F.col("os_name").isNull() & F.col("os_vendor").isNotNull()).count(),
    "os_family = unknown_<вендор>")
log("device", "os_name и os_vendor пустые",
    dev.filter(F.col("os_name").isNull() & F.col("os_vendor").isNull()).count(),
    "os_family = unknown, флаг os_unknown")

dev = (dev.withColumn("brand", F.coalesce("brand", F.lit("UNKNOWN")))
          .withColumn("os_known", F.col("os_name").isNotNull().cast("int"))
          .withColumn("os_family", F.coalesce(F.col("os_name"),
                                              F.concat(F.lit("unknown_"), F.col("os_vendor")),
                                              F.lit("unknown")))
          .withColumn("is_smartphone", F.col("os_name").isin(SMARTPHONE_OS).cast("int")))

dev_s = dev.groupBy("msisdn").agg(
    F.count("*").alias("n_devices"),
    F.countDistinct("brand").alias("n_brands"),
    F.max("is_smartphone").alias("has_smartphone"),
    F.max((F.col("os_name") == "Android").cast("int")).alias("has_android"),
    F.max((F.col("os_name") == "iOS").cast("int")).alias("has_ios"),
    F.min("os_known").alias("all_os_known"),
    F.max("os_known").alias("any_os_known"),
    F.concat_ws("|", F.sort_array(F.collect_set("brand"))).alias("brands"),
    F.concat_ws("|", F.sort_array(F.collect_set("os_family"))).alias("os_families"),
)
dev_s = (dev_s
    .withColumn("changed_device", (F.col("n_devices") > 1).cast("int"))
    .withColumn("only_feature_phone",
                ((F.col("all_os_known") == 1)
                 & (F.coalesce("has_smartphone", F.lit(0)) == 0)).cast("int"))
    .withColumn("os_unknown", (F.col("any_os_known") == 0).cast("int"))
    .withColumn("has_smartphone", F.coalesce("has_smartphone", F.lit(0)))
    .withColumn("has_android", F.coalesce("has_android", F.lit(0)))
    .withColumn("has_ios", F.coalesce("has_ios", F.lit(0)))
    .drop("all_os_known", "any_os_known")
    .cache())
log("device", "абоненты с несколькими устройствами",
    dev_s.filter("n_devices > 1").count(), "changed_device = 1, все устройства описаны признаками")
dev_s.write.mode("overwrite").parquet(f"{CLEAN}/device")

# ============================== REV ==============================
rev_raw = (read("rev")
           .select("msisdn",
                   F.col("week_number").cast("int").alias("week"),
                   F.col("revenue_usd").cast("double").alias("revenue")))
n_rev_raw = rev_raw.count()
rev = rev_raw.dropDuplicates(["msisdn", "week"]).cache()
log("rev", "дубли пары (msisdn, week)", n_rev_raw - rev.count(), "удалены")

span = rev.groupBy("msisdn").agg(F.min("week").alias("first_week"))
grid = span.select("msisdn", "first_week",
                   F.explode(F.expr(f"sequence(first_week, {LAST_WEEK})")).alias("week"))
rev_full = (grid.join(rev, ["msisdn", "week"], "left")
                .withColumn("is_filled", F.col("revenue").isNull().cast("int"))
                .withColumn("revenue", F.coalesce("revenue", F.lit(0.0))))

p999 = rev.approxQuantile("revenue", [0.999], 0.0001)[0]
med = rev.groupBy("msisdn").agg(F.expr("percentile_approx(revenue, 0.5)").alias("median_rev"))
rev_full = (rev_full.join(med, "msisdn", "left")
            .withColumn("outlier_global", (F.col("revenue") > p999).cast("int"))
            .withColumn("spike_local",
                        ((F.col("is_filled") == 0)
                         & (F.col("revenue") > 3 * F.col("median_rev"))).cast("int"))
            .cache())

log("rev", "пропущенные недели от первой активности до 35-й",
    rev_full.filter("is_filled = 1").count(), "revenue = 0, флаг is_filled")
log("rev", f"выручка выше 99,9-го перцентиля ({p999:.2f} USD)",
    rev_full.filter("outlier_global = 1").count(), "оставлено, флаг outlier_global")
log("rev", "неделя выше 3x медианы абонента",
    rev_full.filter("spike_local = 1").count(), "оставлено, флаг spike_local")
rev_full.write.mode("overwrite").parquet(f"{CLEAN}/rev")

# ============================== ЦЕЛОСТНОСТЬ ==============================
k_rev = rev.select("msisdn").distinct()
log("rev", "абоненты без записи в crm",
    k_rev.join(crm_s.select("msisdn"), "msisdn", "left_anti").count(), "оставлены, флаг has_crm")
log("rev", "абоненты без записи в device",
    k_rev.join(dev_s.select("msisdn"), "msisdn", "left_anti").count(), "оставлены, флаг has_device")

# ============================== ОТЧЁТ ==============================
print("\nИтог: crm", crm_s.count(), "| device", dev_s.count(), "| rev (строк)", rev_full.count())
rep = spark.createDataFrame(report, ["table", "rule", "affected", "action"])
rep.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{CLEAN}/dq_report")
rep.show(50, truncate=False)

spark.stop()
