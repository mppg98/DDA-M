from pathlib import Path
from pyspark.sql import SparkSession

# --- Paths (relative to this file, so the repo works on any machine) -------------
CODE_DIR = Path(__file__).resolve().parent
PROJECT_DIR = CODE_DIR.parent                      # .../INFO/DDAM_PROJECT
INFO_DIR = PROJECT_DIR.parent                      # .../INFO

# Default location of the raw CSV (change it if yours is somewhere else)
RAW_CSV = Path(r"C:\Users\paula\Documents\UNIPI\3 SEMESTER\DISTRIBUTED DATA ANALYSIS AND MINING\INFO\reddit_mh_age_annotated_dataset\reddit_mh_age_annotated_dataset\reddit_mh_age_ddam2026.csv")

DATA_DIR = PROJECT_DIR / "data"                    # everything we write goes here
RAW_PARQUET = DATA_DIR / "raw_parquet"             # full CSV converted to Parquet
POSTS_PARQUET = DATA_DIR / "clean_posts"           # cleaned POSTS table
COMMENTS_PARQUET = DATA_DIR / "clean_comments"     # cleaned COMMENTS table


def p(path):
    """Spark likes forward slashes, also on Windows."""
    return str(path).replace("\\", "/")


def get_spark(app_name="DDAM-reddit", driver_memory="6g", shuffle_partitions=16):
    """Local SparkSession using all cores.

    driver_memory: lower it (e.g. '3g') if your laptop has little RAM.
    shuffle_partitions: default is 200, which is far too many for a laptop.
    """
    spark = (SparkSession.builder
             .appName(app_name)
             .master("local[*]")
             .config("spark.driver.memory", driver_memory)
             .config("spark.sql.shuffle.partitions", shuffle_partitions)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "false")
             .getOrCreate())
    
    spark.sparkContext.setLogLevel("ERROR")        # less noise in the console
    return spark
