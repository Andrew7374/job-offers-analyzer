from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, IntegerType, ArrayType, FloatType, \
    DateType, BooleanType
import os
from pyspark.sql.functions import *

os.environ['HADOOP_HOME'] = r"D:\hadoop"          # katalog, gdzie masz winutils.exe
os.environ['hadoop.home.dir'] = r"D:\hadoop"

# Inicjalizacja SparkSession z konektorem MongoDB
spark = SparkSession.builder \
    .appName("job-offers-analyzer") \
    .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.2.0") \
    .config("spark.mongodb.read.connection.uri", "mongodb://admin:secret@localhost:27017") \
    .getOrCreate()

# schemas - osobny plik
nofluffjobs_schema = StructType(
    [
        StructField("_id", StringType(), True),
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),    # company
        StructField("title", StringType(), True),
        StructField("seniority", StringType(), True),
    ]
)

solidjobs_schema = StructType(
    [
        StructField("_id", StringType(), True),
        StructField("id", StringType(), True),
        StructField("companyName", StringType(), True),
        StructField("jobTitle", StringType(), True),
        StructField("experienceLevel", StringType(), True),
    ]
)

target_schema = StructType([
    StructField('_id', IntegerType(), False),
    StructField('external_id', StringType(), False),
    StructField('title', StringType(), False),
    StructField('company', StringType(), False),
    StructField('skills_required', ArrayType(StringType()), True),
    StructField('skills_nice_to_have', ArrayType(StringType()), True),
    StructField('languages', ArrayType(StringType()), True),
    StructField('workplace_type', StringType(), True), # can be array
    StructField('employment_type', StringType(), True),    # part_time/full_time
    StructField('contract_type', StringType(), True),    # contract(uop)/b2b
    StructField('seniority', ArrayType(StringType()), True),    # can be array [junior, mid]
    StructField('salary_min', FloatType(), True),
    StructField('salary_max', FloatType(), True),
    StructField('currency', StringType(), True),
    StructField('country', StringType(), True),
    StructField('city', StringType(), True),
    StructField('street', StringType(), True),  # niepotrzebne?
    StructField('latitude', FloatType(), True),
    StructField('longitude', FloatType(), True),
    StructField('locations', ArrayType(StringType()), True),    # oferta posiada opcje kilku lokacji, bedzie sie duplikowac na mapie
    StructField('publication_date', TimestampType(), True),
    StructField('refresh_date', TimestampType(), True),
    StructField('expire_date', TimestampType(), True),
    StructField('interview_online', BooleanType(), True),
])

# funkcje transform - osobny plik
def transform_nofluffjobs(df: DataFrame) -> DataFrame:
    return df.select(
        col('service_name'),
        col('_id'),
        col('id').alias('external_id'),
        col('name').alias('company'),
        col('title'),
        from_json(col('seniority'), ArrayType(StringType())).alias('seniority'),
    )

def transform_solidjobs(df: DataFrame) -> DataFrame:
    return df.select(
        col('service_name'),
        col('_id'),
        col('id').alias('external_id'),
        col('companyName').alias('company'),
        col('jobTitle').alias('title'),
        array(col('experienceLevel')).alias('seniority'),
    )

# Odczyt danych z bazy i kolekcji
df_nofluffjobs = spark.read.format("mongodb") \
    .option("database", "job_offers") \
    .option("collection", "offers_raw_nofluffjobs") \
    .schema(schema=nofluffjobs_schema) \
    .load().withColumn('service_name', lit('nofluffjobs'))

df_nofluffjobs.printSchema()
df_nofluffjobs.show(5, truncate=False)

df_solidjobs = spark.read.format("mongodb") \
    .option("database", "job_offers") \
    .option("collection", "offers_raw_solidjobs") \
    .schema(schema=solidjobs_schema) \
    .load().withColumn('service_name', lit('solidjobs'))

df_solidjobs.printSchema()
df_solidjobs.show(5, truncate=False)

# Czyszczenie / normalizacja
df_nofluffjobs_clean = transform_nofluffjobs(df_nofluffjobs)
df_solidjobs_clean = transform_solidjobs(df_solidjobs)

df_nofluffjobs_clean.printSchema()
#df_nofluffjobs_clean.show(5, truncate=False)
df_solidjobs_clean.printSchema()
#df_solidjobs_clean.show(5, truncate=False)

df_all_clean = df_nofluffjobs_clean.unionByName(df_solidjobs_clean)
df_all_clean.show(20, truncate=False)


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



