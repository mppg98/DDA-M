import time
from pyspark.sql.types import StructType, StructField, StringType
from MAIN.PARQUET.spark_utils import get_spark, p, RAW_CSV, RAW_PARQUET

EXPECTED_POSTS = 604_852
EXPECTED_COMMENTS = 3_833_749


spark = get_spark("00-load-csv", driver_memory="6g")

columns = ["post_id", "comment_id", "is_comment", "username", "subreddit", "category",
           "created_utc", "date", "month", "link_id", "parent_id",
           "post_length", "comment_length", "text", "age_group"]
schema = StructType([StructField(c, StringType(), True) for c in columns])

t0 = time.time()
df = (spark.read
      .option("header", True)
      .option("multiLine", True)  
      .option("quote", '"')
      .option("escape", '"')          
      .option("encoding", "UTF-8")
      .option("mode", "PERMISSIVE")
      .schema(schema)                
      .csv(p(RAW_CSV)))

(df.repartition(16)
   .write.mode("overwrite")
   .parquet(p(RAW_PARQUET)))
print(f"CSV -> Parquet done in {(time.time() - t0) / 60:.1f} min")


raw = spark.read.parquet(p(RAW_PARQUET))
total = raw.count()
posts = raw.filter(raw.is_comment == "False").count()
comments = raw.filter(raw.is_comment == "True").count()
print(f"rows total   : {total:,}   (expected {EXPECTED_POSTS + EXPECTED_COMMENTS:,})")
print(f"posts        : {posts:,}   (expected {EXPECTED_POSTS:,})")
print(f"comments     : {comments:,}   (expected {EXPECTED_COMMENTS:,})")
print("rows with other is_comment value:", total - posts - comments)

spark.stop()

