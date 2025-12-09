from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, IntegerType, ArrayType, FloatType, \
    DateType, BooleanType
import os
from pyspark.sql.functions import *
from schemas import *
from normalizers import *
from transformations import *

os.environ['HADOOP_HOME'] = r"D:\hadoop"          # katalog, gdzie masz winutils.exe
os.environ['hadoop.home.dir'] = r"D:\hadoop"

# Inicjalizacja SparkSession z konektorem MongoDB
spark = SparkSession.builder \
    .appName("job-offers-analyzer") \
    .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.2.0") \
    .config("spark.mongodb.read.connection.uri", "mongodb://admin:secret@localhost:27017") \
    .getOrCreate()

# Odczyt danych z bazy i kolekcji
df_nofluffjobs = spark.read.format("mongodb") \
    .option("database", "job_offers") \
    .option("collection", "offers_raw_nofluffjobs") \
    .schema(schema=NOFLUFFJOBS_SCHEMA) \
    .load().withColumn('service_name_sys', lit('nofluffjobs'))

df_nofluffjobs.printSchema()
df_nofluffjobs.show(5, truncate=False)

df_solidjobs = spark.read.format("mongodb") \
    .option("database", "job_offers") \
    .option("collection", "offers_raw_solidjobs") \
    .schema(schema=SOLIDJOBS_SCHEMA) \
    .load().withColumn('service_name_sys', lit('solidjobs'))

df_solidjobs.printSchema()
df_solidjobs.show(5, truncate=False)

df_justjoinit = spark.read.format("mongodb") \
    .option("database", "job_offers") \
    .option("collection", "offers_raw_justjoinit") \
    .schema(schema=JUSTJOINIT_SCHEMA) \
    .load().withColumn('service_name_sys', lit('justjoinit'))

df_justjoinit.printSchema()
df_justjoinit.show(5, truncate=False)

# Czyszczenie / target schema
df_nofluffjobs_clean = transform_nofluffjobs(df_nofluffjobs)
df_solidjobs_clean = transform_solidjobs(df_solidjobs)
df_justjoinit_clean = transform_justjoinit(df_justjoinit)

df_nofluffjobs_clean.printSchema()
#df_nofluffjobs_clean.show(5, truncate=False)
df_solidjobs_clean.printSchema()
#df_solidjobs_clean.show(5, truncate=False)
df_justjoinit_clean.printSchema()
df_justjoinit.show(5, truncate=False)

#df_all_clean = df_nofluffjobs_clean.unionByName(df_solidjobs_clean).unionByName(df_justjoinit_clean)
df_all_clean = df_justjoinit_clean.unionByName(df_solidjobs_clean, True).unionByName(df_solidjobs_clean, True)

df_all_clean.printSchema()

# Normalizacja
df_all_normalized = normalize_all(df_all_clean)

# Prezentacja
df_sample = df_all_normalized.sample(fraction=0.05)  # losowe ograniczenie danych do 5%
df_sample.show(100, truncate=False)



# Agregacje - pomysly

#   1. min/max/srednie zarobki w zaleznosci od lokalizacji
#   2. wykres zarobki, a umiejetnosci + popularnosc umiejetnosci na stanowiskach z obszaru 'Data'
#   3. wykres zarobki, a seniority
#   4. stosunek ilosci ofert remote/stacjonarnie/hybrid
#   5. ktore firmy placa najwiecej? ktore firmy maja najwiecej ofert?
#   6. interaktywna mapa - mam dane lokalizacyjne
#   7. mozna sprobowac tez zrobic cos z opisami firm, np parsowac umiejetnosci stamtad do innej kolumny - nie
#   wszystkie skillsy sa w ogloszeniu w sekcji 'skills', czesto dodatkowe sa tam wrzucane
#



