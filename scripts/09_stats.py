import getpass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

USER = getpass.getuser()
BASE = f"/user/{USER}/cdr_project"

spark = SparkSession.builder.appName("cdr_09_stats").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

jvm = spark.sparkContext._jvm
fs = jvm.org.apache.hadoop.fs.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
lines = []


def out(name, value):
    if isinstance(value, int):
        value = f"{value:,}".replace(",", " ")
    line = f"{name:<55} {value}"
    print(line)
    lines.append(line)


def title(text):
    print("\n== " + text)
    lines.append("\n== " + text)


def size_mb(path):
    p = jvm.org.apache.hadoop.fs.Path(path)
    return round(fs.getContentSummary(p).getLength() / 2**20, 1) if fs.exists(p) else None


def read_any(path):
    try:
        return spark.read.parquet(path)
    except Exception:
        return spark.read.csv(path, header=True)


def raw(name):
    return spark.read.csv(f"{BASE}/raw/{name}", header=True, inferSchema=False)


def empty(c):
    return F.col(c).isNull() | (F.trim(F.col(c)) == "")


title("1. Исходные данные")
crm, dev, rev = raw("crm"), raw("device"), raw("rev")
n_crm, n_dev, n_rev = crm.count(), dev.count(), rev.count()
out("crm: записей", n_crm)
out("device: записей", n_dev)
out("rev: записей", n_rev)
out("Всего записей", n_crm + n_dev + n_rev)
out("Объём raw, МБ", size_mb(f"{BASE}/raw"))
out("Уникальных абонентов в crm", crm.select("msisdn").distinct().count())
out("Абонентов с выручкой (rev)", rev.select("msisdn").distinct().count())
out("Абонентов с устройствами (device)", dev.select("msisdn").distinct().count())

week_col = next(c for c in rev.columns if "week" in c.lower())
rev_w = rev.withColumn("w", F.col(week_col).cast("int"))
wr = rev_w.agg(F.min("w"), F.max("w")).first()
out("Недели выручки", f"{wr[0]}–{wr[1]}")

title("2. Качество crm")
crm_u = crm.dropDuplicates()
n_crm_u = crm_u.count()
out("Полных дублей", n_crm - n_crm_u)
multi = crm_u.groupBy("msisdn").count().filter("count > 1").count()
out("Абонентов с несколькими записями", multi)
out("Вариантов записи пола (без пустых)", crm.filter(~empty("gender")).select("gender").distinct().count())
out("Записей с пустым полом", crm.filter(empty("gender")).count())
yob = F.col("year_of_birth").cast("int")
out("Год рождения вне 1930–2010", crm.filter(yob.isNotNull() & ((yob < 1930) | (yob > 2010))).count())
out("Максимальный год рождения", crm.agg(F.max(yob)).first()[0])

title("3. Выручка после очистки")
clean_rev = read_any(f"{BASE}/clean/rev")
if "is_filled" in clean_rev.columns:
    out("Заполненных нулём недель (is_filled)", int(clean_rev.agg(F.sum(F.col("is_filled").cast("int"))).first()[0]))
first = rev_w.groupBy("msisdn").agg(F.min("w").alias("first_week"))
out("Абонентов, впервые появившихся в неделях 32+", first.filter("first_week >= 32").count())
out("Абонентов с выручкой в неделях 22–31", first.filter("first_week <= 31").count())

title("4. Датасеты")
ds = {
    "1_subscriber_features": f"{BASE}/datasets/1_subscriber_features.parquet",
    "2_weekly_revenue_panel": f"{BASE}/datasets/2_weekly_revenue_panel.parquet",
    "3_weekly_revenue_anomalies": f"{BASE}/datasets/3_weekly_revenue_anomalies.parquet",
    "4_profiles_full": f"{BASE}/datasets/4_profiles_full.parquet",
    "4_profiles_with_device": f"{BASE}/datasets/4_profiles_with_device.parquet",
}
frames = {k: spark.read.parquet(v) for k, v in ds.items()}
for k, df in frames.items():
    out(f"{k}: строк", df.count())

a = frames["3_weekly_revenue_anomalies"]
out("Внесённых аномалий", int(a.agg(F.sum(F.col("is_injected").cast("int"))).first()[0]))
for r in a.filter(F.col("is_injected").cast("int") == 1).groupBy("injection_type").count().orderBy("injection_type").collect():
    out(f"  {r['injection_type']}", r["count"])

p = frames["4_profiles_full"]
for r in p.groupBy("gender").count().orderBy(F.desc("count")).collect():
    out(f"Пол: {r['gender']}", r["count"])
out("gender_conflict", int(p.agg(F.sum(F.col("gender_conflict").cast("int"))).first()[0]))
out("yob_conflict", int(p.agg(F.sum(F.col("yob_conflict").cast("int"))).first()[0]))

title("5. Parquet и CSV")
pq = sum(size_mb(f"{BASE}/datasets/{n}.parquet") or 0 for n in ["1_subscriber_features", "2_weekly_revenue_panel", "3_weekly_revenue_anomalies", "4_profiles_with_device"])
cs = sum(size_mb(f"{BASE}/datasets/{n}_csv") or 0 for n in ["1_subscriber_features", "2_weekly_revenue_panel", "3_weekly_revenue_anomalies", "4_profiles_with_device"])
out("Parquet (датасеты 1–3, 4 с устройствами), МБ", round(pq, 1))
out("CSV (те же датасеты), МБ", round(cs, 1))
out("CSV / Parquet", round(cs / pq, 1) if pq else None)

with open("stats.txt", "w") as f:
    f.write("\n".join(lines) + "\n")
print("\nсохранено в stats.txt")
spark.stop()
