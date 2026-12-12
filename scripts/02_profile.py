
import getpass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

USER = getpass.getuser()
BASE = f"/user/{USER}/cdr_project/raw"

spark = SparkSession.builder.appName("cdr_02_profile").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def read(name):
    return spark.read.csv(f"{BASE}/{name}", header=True, inferSchema=False)


crm, dev, rev = read("crm"), read("device"), read("rev")
tables = {"crm": crm, "device": dev, "rev": rev}

MSISDN_RE = r"^[0-9a-f]{32}$"


def title(text):
    print("\n" + "=" * 70 + f"\n{text}\n" + "=" * 70)


title("1. Строки, уникальные msisdn, колонки")
for name, df in tables.items():
    df = df.cache()
    tables[name] = df
    n = df.count()
    n_msisdn = df.select("msisdn").distinct().count()
    print(f"{name:7s} rows={n:>12,}  distinct_msisdn={n_msisdn:>12,}  columns={df.columns}")

crm, dev, rev = tables["crm"], tables["device"], tables["rev"]

title("2. Пропуски (null или пустая строка) по колонкам")
for name, df in tables.items():
    exprs = [
        F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)).alias(c)
        for c in df.columns
    ]
    print(f"--- {name}")
    df.agg(*exprs).show(truncate=False)

title("3. msisdn не соответствует формату hex-32")
for name, df in tables.items():
    bad_df = df.filter(~F.lower(F.col("msisdn")).rlike(MSISDN_RE))
    bad = bad_df.count()
    print(f"{name:7s} bad_format={bad:,}")
    if bad:
        bad_df.select("msisdn").show(5, False)

title("4. Полностью повторяющиеся строки")
for name, df in tables.items():
    print(f"{name:7s} exact_duplicates={df.count() - df.dropDuplicates().count():,}")

title("5. Значения категориальных колонок (топ-25)")
cat_cols = {
    "crm": ["gender", "system_status", "mobile_type", "value_segment"],
    "device": [c for c in dev.columns if c not in ("msisdn", "imei_tac", "model_name")],
}
for name, cols in cat_cols.items():
    for c in cols:
        print(f"--- {name}.{c}  (distinct={tables[name].select(c).distinct().count():,})")
        tables[name].groupBy(c).count().orderBy(F.desc("count")).show(25, truncate=False)

title("6. crm.year_of_birth")
yob = crm.withColumn("yob", F.col("year_of_birth").cast("int"))
print("не число:", yob.filter(F.col("year_of_birth").isNotNull() & F.col("yob").isNull()).count())
yob.select(F.min("yob"), F.max("yob"),
           F.expr("percentile_approx(yob, array(0.01,0.5,0.99))")).show(truncate=False)
print("вне диапазона 1930-2010:", yob.filter((F.col("yob") < 1930) | (F.col("yob") > 2010)).count())
print("в будущем (> 2026):", yob.filter(F.col("yob") > 2026).count())

title("7. rev: week_number и revenue_usd")
r = (rev.withColumn("week", F.col("week_number").cast("int"))
        .withColumn("revenue", F.col("revenue_usd").cast("double")))
print("week не число:", r.filter(F.col("week").isNull()).count())
print("revenue не число:", r.filter(F.col("revenue").isNull()).count())
print("revenue < 0:", r.filter(F.col("revenue") < 0).count())
print("revenue == 0:", r.filter(F.col("revenue") == 0).count())
r.groupBy("week").count().orderBy("week").show(30)
r.select(
    F.min("revenue"), F.max("revenue"), F.mean("revenue"), F.stddev("revenue"),
    F.expr("percentile_approx(revenue, array(0.5,0.9,0.99,0.999))").alias("p50_p90_p99_p999"),
).show(truncate=False)
print("дубли пары (msisdn, week):",
      r.groupBy("msisdn", "week").count().filter("count > 1").count())
print("--- сколько недель есть у абонента")
(r.groupBy("msisdn").agg(F.countDistinct("week").alias("n_weeks"))
   .groupBy("n_weeks").count().orderBy("n_weeks").show(20))

title("8. device: устройств на один msisdn")
(dev.groupBy("msisdn").count().withColumnRenamed("count", "n_devices")
    .groupBy("n_devices").count().orderBy("n_devices").show(20))

title("9. Пересечение msisdn между таблицами")
k_crm = crm.select("msisdn").distinct()
k_dev = dev.select("msisdn").distinct()
k_rev = rev.select("msisdn").distinct()
print("rev ∩ crm:          ", k_rev.join(k_crm, "msisdn").count())
print("rev ∩ device:       ", k_rev.join(k_dev, "msisdn").count())
print("rev ∩ crm ∩ device: ", k_rev.join(k_crm, "msisdn").join(k_dev, "msisdn").count())
print("device ∩ crm:       ", k_dev.join(k_crm, "msisdn").count())

title("10. system_status среди абонентов из rev")
k_rev.join(crm, "msisdn").groupBy("system_status").count().orderBy(F.desc("count")).show()

spark.stop()
