import os
import time
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

# --- Paths ---
PROJECT_DIR = Path(__file__).resolve().parents[2]            # .../DDA-M
RAW_CSV     = str(PROJECT_DIR / "reddit_mh_age_ddam2026.csv").replace("\\", "/")
RAW_PARQUET = str(PROJECT_DIR / "data" / "raw_parquet").replace("\\", "/")

# --- Spark session ---
spark = (SparkSession.builder
            .appName("00-load-csv")
            .master("local[*]")
            .config("spark.driver.memory", "6g")
            .config("spark.sql.shuffle.partitions", 16)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "false")
            .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# --- Schema: everything as string, cast later in the cleaning step ---
columns = ["post_id", "comment_id", "is_comment", "username", "subreddit", "category",
           "created_utc", "date", "month", "link_id", "parent_id",
           "post_length", "comment_length", "text", "age_group"]
schema = StructType([StructField(c, StringType(), True) for c in columns])

# --- CSV -> Parquet ---
t0 = time.time()
df = (spark.read
      .option("header", True)
      .option("multiLine", True)
      .option("quote", '"')
      .option("escape", '"')
      .option("encoding", "UTF-8")
      .option("mode", "PERMISSIVE")
      .schema(schema)
      .csv(RAW_CSV))

(df.repartition(16)
   .write.mode("overwrite")
   .parquet(RAW_PARQUET))
print(f"CSV -> Parquet done in {(time.time() - t0) / 60:.1f} min")

# --- Quick check ---
raw = spark.read.parquet(RAW_PARQUET)
total    = raw.count()
posts    = raw.filter(raw.is_comment == "False").count()
comments = raw.filter(raw.is_comment == "True").count()
print(f"rows total : {total:,}")
print(f"posts      : {posts:,}")
print(f"comments   : {comments:,}")

spark.stop()
