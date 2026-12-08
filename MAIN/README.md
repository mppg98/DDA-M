# Reddit Mental Health Age-Annotated: code

Project for *Distributed Data Analysis and Mining* (UNIPI), Group 2.
The code is written in PySpark and runs in local mode on one machine.

## 1. Folder layout

The notebooks find the project folder from their own location, so keep this layout:

DDA-M/  (project root)

  reddit_mh_age_ddam2026.csv  (not pushed because of the size)

    data/  (folder created by the code of 1.Parquet after running it, not pushed because of the size )

    raw_parquet/  

    clean_parquet/

      posts/  

      comments/

  
  MAIN/ ( main source)

    1.PARQUET/

      00_load_csv_to_parquet.py

    2.DATA_EXPLORATION/

      01_Data_Understanding_Reddit.ipynb

      02_clean_and_split.ipynb

    3. ANALYSIS/
   
      03_A0.ipynb

      03_A1.ipynb

      03_A2.ipynb
      
      03_A3.ipynb
      
      03_A4.ipynb
      
      03_M1.ipynb
      
      03_M2.ipynb


Memory: the Spark session uses 6 GB of driver memory and 16 shuffle partitions. The M2 notebook uses 2.5 GB and 8 partitions. If the machine has less RAM, lower `spark.driver.memory` in the first cell.


Notes:
- Step 0 is a Python script. Run it from a terminal: `python MAIN/1.PARQUET/00_load_csv_to_parquet.py`
- Steps 1 to 9 are notebooks: Each notebook starts its own Spark session and stops it at the end.
- Steps 3 to 9 do not depend on each other.
- Step 1 is only for exploration.  
- M2 is the slowest notebook, because it trains 12 models and runs several robustness tests. 
