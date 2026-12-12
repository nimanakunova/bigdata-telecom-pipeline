import getpass

from pyspark.sql import SparkSession

USER = getpass.getuser()
BASE = f"/user/{USER}/cdr_project"
DB = f"{USER}_cdr"

spark = SparkSession.builder.appName("cdr_07_hive_ddl").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

PARQUET = {
    "ds1_features": "datasets/1_subscriber_features.parquet",
    "ds2_panel": "datasets/2_weekly_revenue_panel.parquet",
    "ds3_anomalies": "datasets/3_weekly_revenue_anomalies.parquet",
    "ds4_profiles": "datasets/4_profiles_full.parquet",
    "ds4_profiles_dev": "datasets/4_profiles_with_device.parquet",
}

out = [f"CREATE DATABASE IF NOT EXISTS {DB};", f"USE {DB};", ""]

for table, path in PARQUET.items():
    schema = spark.read.parquet(f"{BASE}/{path}").schema
    cols = ",\n  ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in schema.fields)
    out += [
        f"DROP TABLE IF EXISTS {table};",
        f"CREATE EXTERNAL TABLE {table} (\n  {cols}\n)\nSTORED AS PARQUET\nLOCATION '{BASE}/{path}';",
        "",
    ]
    print(table, [f.name for f in schema.fields])

crm_cols = spark.read.csv(f"{BASE}/raw/crm", header=True).columns
cols = ",\n  ".join(f"`{c}` string" for c in crm_cols)
out += [
    "DROP TABLE IF EXISTS raw_crm;",
    "CREATE EXTERNAL TABLE raw_crm (\n  " + cols + "\n)\n"
    "ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'\n"
    "STORED AS TEXTFILE\n"
    f"LOCATION '{BASE}/raw/crm'\n"
    "TBLPROPERTIES ('skip.header.line.count'='1');",
]
print("raw_crm", crm_cols)

with open("hive_tables.hql", "w") as f:
    f.write("\n".join(out) + "\n")
print("written hive_tables.hql")
spark.stop()
