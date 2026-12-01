# Databricks notebook source
# MAGIC %md
# MAGIC # Portfolio Medallion (Bronze -> Silver -> Gold) on Delta Lake
# MAGIC Runs on Databricks Free Edition (serverless). Builds a medallion in Unity Catalog
# MAGIC (`workspace.portfolio`), demonstrates MERGE, Time Travel, OPTIMIZE and a Spark MLlib model.

# COMMAND ----------

import datetime, random
from pyspark.sql import functions as F, Window

CAT = "workspace"
SCH = "portfolio"
spark.sql(f"create schema if not exists {CAT}.{SCH}")

# --- Bronze: raw, imperfect events (nulls + duplicates on purpose) ---
random.seed(42)
langs = ['Python', 'TypeScript', 'Go', 'Java', 'C#', 'HCL', 'Rust', 'JavaScript']
repos = [f"repo-{i:03d}" for i in range(1, 121)]
lang_map = {r: random.choice(langs) for r in repos}
base_stars = {r: random.randint(0, 3000) for r in repos}
base_size = {r: random.randint(50, 50000) for r in repos}

rows = []
for i, r in enumerate(repos):
    for m in range(random.randint(1, 4)):
        stars = base_stars[r] + m * random.randint(0, 50)
        size = base_size[r] + m * random.randint(0, 200)
        ts = datetime.datetime(2025, 1, 1) + datetime.timedelta(days=random.randint(0, 600))
        lang = None if (i % 17 == 0 and m == 0) else lang_map[r]
        rows.append((r, lang, int(size), int(stars), ts))
for r in repos[:5]:
    rows.append((r, lang_map[r], base_size[r], base_stars[r], datetime.datetime(2024, 1, 1)))

schema = "repo string, language string, size_kb long, stars long, event_ts timestamp"
df = spark.createDataFrame(rows, schema)
df.write.mode("overwrite").format("delta").saveAsTable(f"{CAT}.{SCH}.bronze_events")
print("BRONZE_ROWS", spark.table(f"{CAT}.{SCH}.bronze_events").count())

# COMMAND ----------

# --- Silver: dedupe to latest per repo, impute missing language, add size_mb ---
w = Window.partitionBy("repo").orderBy(F.col("event_ts").desc())
silver = (
    spark.table(f"{CAT}.{SCH}.bronze_events")
    .withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1).drop("rn")
    .withColumn("language", F.coalesce(F.col("language"), F.lit("Unknown")))
    .withColumn("size_mb", F.round(F.col("size_kb") / 1024.0, 1))
)
silver.write.mode("overwrite").format("delta").saveAsTable(f"{CAT}.{SCH}.silver_repos")
print("SILVER_ROWS", spark.table(f"{CAT}.{SCH}.silver_repos").count())

# COMMAND ----------

# --- Gold: aggregations ---
gold = (
    spark.table(f"{CAT}.{SCH}.silver_repos").groupBy("language")
    .agg(F.count("*").alias("repos"), F.round(F.avg("stars"), 1).alias("avg_stars"),
         F.round(F.sum("size_kb") / 1024.0, 1).alias("total_mb"))
    .orderBy(F.col("repos").desc())
)
gold.write.mode("overwrite").format("delta").saveAsTable(f"{CAT}.{SCH}.gold_by_language")

act = (
    spark.table(f"{CAT}.{SCH}.silver_repos")
    .withColumn("month", F.date_trunc("month", F.col("event_ts")))
    .groupBy("month").agg(F.count("*").alias("events")).orderBy("month")
)
act.write.mode("overwrite").format("delta").saveAsTable(f"{CAT}.{SCH}.gold_activity")

# COMMAND ----------

# --- MERGE (upsert current state) + Time Travel + OPTIMIZE ---
spark.sql(f"create table if not exists {CAT}.{SCH}.gold_repo_current (repo string, language string, stars long, size_kb long) using delta")
spark.sql(f"""merge into {CAT}.{SCH}.gold_repo_current t
using (select repo, language, stars, size_kb from {CAT}.{SCH}.silver_repos) s
on t.repo = s.repo
when matched then update set t.language = s.language, t.stars = s.stars, t.size_kb = s.size_kb
when not matched then insert (repo, language, stars, size_kb) values (s.repo, s.language, s.stars, s.size_kb)""")

before = spark.sql(f"select stars from {CAT}.{SCH}.gold_repo_current where repo='repo-001'").collect()[0][0]
spark.sql(f"update {CAT}.{SCH}.gold_repo_current set stars = stars + 1000 where repo='repo-001'")
after = spark.sql(f"select stars from {CAT}.{SCH}.gold_repo_current where repo='repo-001'").collect()[0][0]
try:
    old = spark.sql(f"select stars from {CAT}.{SCH}.gold_repo_current version as of 0 where repo='repo-001'").collect()[0][0]
except Exception as e:
    old = None
    print("TT_NOTE", str(e)[:90])
print("TIME_TRAVEL_ before/after/v0:", before, after, old)
print("HISTORY_VERSIONS", spark.sql(f"describe history {CAT}.{SCH}.gold_repo_current").count())

spark.sql(f"optimize {CAT}.{SCH}.silver_repos zorder by (language)")

# COMMAND ----------

# --- MLlib: predict stars from size + language ---
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator

mls = spark.table(f"{CAT}.{SCH}.silver_repos")
idx = StringIndexer(inputCol="language", outputCol="lang_idx", handleInvalid="keep").fit(mls)
asm = VectorAssembler(inputCols=["size_kb", "lang_idx"], outputCol="features")
train = asm.transform(idx.transform(mls)).select("features", F.col("stars").cast("double").alias("label")).na.drop()
lr = LinearRegression(featuresCol="features", labelCol="label").fit(train)
rmse = RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="rmse").evaluate(lr.transform(train))
print("ML_RMSE", round(rmse, 2))

display(gold)
display(act)
