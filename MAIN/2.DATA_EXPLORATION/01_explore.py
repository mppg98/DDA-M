import sys
from pathlib import Path
sys.path.append(str(Path(__file__).resolve().parents[1] / "1.PARQUET"))
from pyspark.sql import functions as F
from spark_utils import get_spark, p, RAW_PARQUET, DATA_DIR

spark = get_spark("01-explore")
df = spark.read.parquet(p(RAW_PARQUET))

# Types are fixed here only for exploring (the real cleaning is in script 02)
df = (df.withColumn("is_comment", F.col("is_comment") == "True")
        .withColumn("created_utc", F.col("created_utc").cast("long"))
        .withColumn("post_length", F.col("post_length").cast("int"))
        .withColumn("comment_length", F.col("comment_length").cast("int"))
        .withColumn("date", F.to_date("date")))
df.cache()   # we will use df many times: keep it in memory after the first action

# ---------------------------------------------------------------------------------
print("\n=== 1. Schema, number of rows and columns ===")
df.printSchema()
print("rows:", f"{df.count():,}", "| columns:", len(df.columns))

# ---------------------------------------------------------------------------------
print("\n=== 2. Posts vs comments ===")
df.groupBy("is_comment").count().show()

# ---------------------------------------------------------------------------------
print("\n=== 3. Null values per column, separately for posts and comments ===")
# Expected: post-only columns are null for comments and vice versa (structural nulls).
# That is exactly why we split the data in two tables.
null_counts = [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]
df.groupBy("is_comment").agg(*null_counts).show(truncate=False, vertical=True)

# ---------------------------------------------------------------------------------
print("\n=== 4. Categorical columns: cardinality and class balance ===")
for c in ["category", "age_group", "subreddit"]:
    print(f"{c}: {df.select(c).distinct().count()} distinct values")

print("Records per category (posts / comments):")
(df.groupBy("category")
   .agg(F.sum((~F.col("is_comment")).cast("int")).alias("posts"),
        F.sum(F.col("is_comment").cast("int")).alias("comments"))
   .orderBy(F.desc("posts")).show(truncate=False))

print("Records per age group (target candidate!):")
(df.groupBy("age_group")
   .agg(F.sum((~F.col("is_comment")).cast("int")).alias("posts"),
        F.sum(F.col("is_comment").cast("int")).alias("comments"),
        F.countDistinct("username").alias("users"))
   .show(truncate=False))

print("Age group and category")
(df.groupBy("category", "age_group")
   .agg(F.sum((~F.col("is_comment")).cast("int")).alias("posts"),
        F.sum(F.col("is_comment").cast("int")).alias("comments"),
        F.countDistinct("username").alias("users"))
   .orderBy("category", "age_group")
   .show(truncate=False))


print("Top 15 subreddits:")
df.groupBy("subreddit").count().orderBy(F.desc("count")).show(15, truncate=False)

# ---------------------------------------------------------------------------------
print("\n=== 5. Users ===")
print("distinct users:", f"{df.select('username').distinct().count():,}")
print("Records per user (describe):")
df.groupBy("username").count().select("count").describe().show()

# ---------------------------------------------------------------------------------
print("\n=== 6. Time range and monthly activity ===")
df.select(F.min("date").alias("first_day"), F.max("date").alias("last_day")).show()
monthly = (df.withColumn("ym", F.date_format("date", "yyyy-MM"))
             .groupBy("ym").count().orderBy("ym"))
monthly.show(60)

# ---------------------------------------------------------------------------------
print("\n=== 7. Length of posts and comments (words) ===")
df.filter(~F.col("is_comment")).select("post_length").describe().show()
df.filter(F.col("is_comment")).select("comment_length").describe().show()
# Quantiles are better than the mean for skewed variables like text length
print("post_length quantiles [1%, 25%, 50%, 75%, 99%]:",
      df.filter(~F.col("is_comment")).approxQuantile("post_length", [.01, .25, .5, .75, .99], 0.01))
print("comment_length quantiles:",
      df.filter(F.col("is_comment")).approxQuantile("comment_length", [.01, .25, .5, .75, .99], 0.01))

# ---------------------------------------------------------------------------------
print("\n=== 8. Partially observed threads (important, see data_description.pdf) ===")
# What fraction of comments point to a post that is NOT in the dataset?
posts_ids = df.filter(~F.col("is_comment")).select(F.col("post_id").alias("link_id")).distinct()
comments = df.filter(F.col("is_comment"))
n_comments = comments.count()
with_post = comments.join(posts_ids, on="link_id", how="left_semi").count()
print(f"comments whose post is in the dataset: {with_post:,} / {n_comments:,} "
      f"({100 * with_post / n_comments:.1f}%)")
print("-> the rest is NOT an error: the post author has no known age.")

# ---------------------------------------------------------------------------------
# Small aggregated tables -> CSV, so you can plot them with pandas/matplotlib.
# (Aggregates are tiny, so toPandas() is safe here; never do it on the full data.)
out = DATA_DIR / "eda_outputs"
out.mkdir(parents=True, exist_ok=True)
try:
    monthly.toPandas().to_csv(out / "monthly_activity.csv", index=False)
    (df.groupBy("category", "age_group", "is_comment").count()
       .toPandas().to_csv(out / "category_age_counts.csv", index=False))
    print("\nSaved small EDA tables in", out)
except ImportError:
    print("pandas not installed: skipping the CSV export of aggregates")

spark.stop()
