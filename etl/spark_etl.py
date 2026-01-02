from pyspark.sql import SparkSession
from schemas import *
from normalizers import *
from transformations import *

# =========================
# 1. Konfiguracja środowiska
# =========================
# Added to system variables
# import os
# os.environ['HADOOP_HOME'] = r"D:\hadoop"
# os.environ['hadoop.home.dir'] = r"D:\hadoop"

# Inicjalizacja SparkSession z konektorem MongoDB
spark = (
    SparkSession.builder.appName("job-offers-analyzer")
    .config(
        "spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.2.0"
    )
    .config(
        "spark.mongodb.read.connection.uri", "mongodb://admin:secret@localhost:27017"
    )
    .getOrCreate()
)

# =========================
# 2. Extract – pobranie danych z MongoDB
# =========================
df_nofluffjobs = (
    spark.read.format("mongodb")
    .option("database", "job_offers")
    .option("collection", "offers_raw_nofluffjobs")
    .schema(schema=NOFLUFFJOBS_SCHEMA)
    .load()
    .withColumn("service_name_sys", lit("nofluffjobs"))
)

df_solidjobs = (
    spark.read.format("mongodb")
    .option("database", "job_offers")
    .option("collection", "offers_raw_solidjobs")
    .schema(schema=SOLIDJOBS_SCHEMA)
    .load()
    .withColumn("service_name_sys", lit("solidjobs"))
)

df_justjoinit = (
    spark.read.format("mongodb")
    .option("database", "job_offers")
    .option("collection", "offers_raw_justjoinit")
    .schema(schema=JUSTJOINIT_SCHEMA)
    .load()
    .withColumn("service_name_sys", lit("justjoinit"))
)

# =========================
# 3. Transform – czyszczenie i dopasowanie do target schema
# =========================
df_nofluffjobs_clean = transform_nofluffjobs(df_nofluffjobs)
df_solidjobs_clean = transform_solidjobs(df_solidjobs)
df_justjoinit_clean = transform_justjoinit(df_justjoinit)

# Wymuszenie wspólnego schematu (TARGET_SCHEMA)
df_justjoinit_enforced = enforce_schema(df_justjoinit_clean, TARGET_SCHEMA)
df_solidjobs_enforced = enforce_schema(df_solidjobs_clean, TARGET_SCHEMA)
df_nofluffjobs_enforced = enforce_schema(df_nofluffjobs_clean, TARGET_SCHEMA)

# =========================
# 4. Union – połączenie wszystkich serwisów w jeden zbiór
# =========================
df_all_clean = df_nofluffjobs_enforced.unionByName(
    df_solidjobs_enforced, allowMissingColumns=True
).unionByName(df_justjoinit_enforced, allowMissingColumns=True)
df_all_clean_enforced = df_justjoinit_enforced.unionByName(
    df_solidjobs_enforced, True
).unionByName(df_nofluffjobs_enforced, True)

df_all_clean_enforced.printSchema()
# df_all_clean_enforced.sample(fraction=0.05).show(300, False)

# =========================
# 5. Normalize – ujednolicenie formatów (skills, remote, salary)
# =========================
df_all_normalized = normalize_all(df_all_clean)

# =========================
# 6. Load – zapis danych do formatu dla Power BI
# =========================
df_all_normalized.write.format("parquet").mode("overwrite").save(
    "output/job_offers_parquet"
)

# =========================
# 7. (Opcjonalnie) Sample – podgląd danych
# =========================
df_all_normalized.sample(fraction=0.05).show(100, truncate=False)
