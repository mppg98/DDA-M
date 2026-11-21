from pathlib import Path
from pyspark.sql import SparkSession
import os

os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

# --- Rutas ---
PROJECT_DIR = Path(__file__).resolve().parents[2]      # .../DDA-M
RAW_CSV = PROJECT_DIR / "reddit_mh_age_ddam2026.csv"
DATA_DIR = PROJECT_DIR / "data"
RAW_CSV = DATA_DIR / "reddit_mh_age_ddam2026.csv"
RAW_PARQUET = DATA_DIR / "raw_parquet"
POSTS_PARQUET = DATA_DIR / "clean_posts"
COMMENTS_PARQUET = DATA_DIR / "clean_comments"

def p(path):
    return str(path).replace("\\", "/")


def get_spark(app_name="DDAM-reddit", driver_memory="6g", shuffle_partitions=16):
    spark = (SparkSession.builder
             .appName(app_name)
             .master("local[*]")
             .config("spark.driver.memory", driver_memory)
             .config("spark.sql.shuffle.partitions", shuffle_partitions)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark