import getpass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

USER = getpass.getuser()
BASE = f"/user/{USER}/cdr_project/raw"

spark = SparkSession.builder.appName("cdr_02b_checks").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

crm = spark.read.csv(f"{BASE}/crm", header=True).dropDuplicates().cache()
dev = spark.read.csv(f"{BASE}/device", header=True).cache()
rev = (spark.read.csv(f"{BASE}/rev", header=True)
       .withColumn("week", F.col("week_number").cast("int"))
       .withColumn("revenue", F.col("revenue_usd").cast("double"))
       .select("msisdn", "week", "revenue").cache())
k_rev = rev.select("msisdn").distinct().cache()


def title(text):
    print("\n" + "=" * 70 + f"\n{text}\n" + "=" * 70)


cols = ["gender", "year_of_birth", "system_status", "mobile_type"]

title("1. crm: msisdn с несколькими разными записями")
g = crm.groupBy("msisdn").agg(
    F.count("*").alias("n_rows"),
    *[F.countDistinct(c).alias(f"n_{c}") for c in cols])
multi = g.filter("n_rows > 1").cache()
print("msisdn с >1 записью:", multi.count())
multi.groupBy("n_rows").count().orderBy("n_rows").show(10)
for c in cols:
    print(f"конфликт по {c}:", multi.filter(F.col(f"n_{c}") > 1).count())
print("--- пример конфликта статуса")
ex = multi.filter("n_system_status > 1").select("msisdn").limit(3)
crm.join(ex, "msisdn").orderBy("msisdn").show(truncate=False)

title("2. Наборы статусов у абонентов из rev")
(crm.join(k_rev, "msisdn")
    .groupBy("msisdn").agg(F.sort_array(F.collect_set("system_status")).alias("statuses"))
    .groupBy("statuses").count().orderBy(F.desc("count")).show(truncate=False))

title("3. device: согласованность os_name и os_vendor")
dev.groupBy("os_name", "os_vendor").count().orderBy(F.desc("count")).show(40, truncate=False)
print("brand и model пустые одновременно:",
      dev.filter(F.col("brand_name").isNull() & F.col("model_name").isNull()).count())

title("4. rev: активность и кандидат в целевую переменную (отток)")
p = rev.groupBy("msisdn").agg(
    F.min("week").alias("first_w"), F.max("week").alias("last_w"),
    F.countDistinct("week").alias("n_weeks"),
    F.sum(F.when(F.col("week") <= 31, 1).otherwise(0)).alias("w_hist"),
    F.sum(F.when(F.col("week") >= 32, 1).otherwise(0)).alias("w_future")).cache()
print("--- первая неделя")
p.groupBy("first_w").count().orderBy("first_w").show(20)
print("--- последняя неделя")
p.groupBy("last_w").count().orderBy("last_w").show(20)
for min_w in [1, 4, 8]:
    base = p.filter(F.col("w_hist") >= min_w)
    n = base.count()
    ch = base.filter("w_future = 0").count()
    print(f"активны >= {min_w} нед. в 22-31: {n}, нет выручки в 32-35: {ch} ({ch / n:.2%})")
print("пропуски недель внутри активного периода:",
      p.filter(F.col("last_w") - F.col("first_w") + 1 > F.col("n_weeks")).count())

title("5. rev: выбросы выручки")
for thr in [30, 40, 50, 100]:
    print(f"revenue > {thr}:", rev.filter(F.col("revenue") > thr).count())
rev.orderBy(F.desc("revenue")).show(10, truncate=False)
med = rev.groupBy("msisdn").agg(F.expr("percentile_approx(revenue, 0.5)").alias("med"))
print("неделя > 3x медианы абонента:",
      rev.join(med, "msisdn").filter(F.col("revenue") > 3 * F.col("med")).count())

title("6. Ссылочная целостность (после удаления полных дублей crm)")
k_crm = crm.select("msisdn").distinct()
k_dev = dev.select("msisdn").distinct()
print("rev без crm:   ", k_rev.join(k_crm, "msisdn", "left_anti").count())
print("rev без device:", k_rev.join(k_dev, "msisdn", "left_anti").count())

spark.stop()
