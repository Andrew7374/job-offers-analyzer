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

justjoinit_schema = StructType(
    [
        StructField("_id", StringType(), True),
        StructField("guid", StringType(), True),
        StructField("companyName", StringType(), True),
        StructField("title", StringType(), True),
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

def transform_justjoinit(df: DataFrame) -> DataFrame:
    return df.select(
        col('service_name'),
        col('_id'),
        col('guid').alias('external_id'),
        col('companyName').alias('company'),
        col('title'),
        array(col('experienceLevel')).alias('seniority'),
    )

def normalize_seniority(values):
    MAPPING = {
        "junior": "junior",
        "regular": "mid",
        "mid": "mid",
        "senior": "senior",
        "lead": "lead",
        # do rozszerzenia
    }

    if not values:
        return None
        # jeśli string
    if isinstance(values, str):
        return MAPPING.get(values.lower().strip(), values.lower().strip())
        # jeśli lista
    if isinstance(values, list):
        return [
            MAPPING.get(v.lower().strip(), v.lower().strip())
            for v in values if v
        ]
    return None

def normalize_seniority2(df):
    #todo przemyslec to jeszcze, bo np dla 'Staż' zwraca 'staż' - nie wiem czy to najlepsze czy nie lepiej zwracac np 'unmapped'
    # + rozkminic jak dziala ten coalesce i transform ponizszy
    mapping = create_map(
        #lit("junior"), lit("junior"),
        lit("regular"), lit("mid"),
        lit("mid"), lit("mid"),
        lit("senior"), lit("senior"),
        lit("lead"), lit("lead")
    )
    return df.withColumn(
        "seniority_norm",
        transform(
            col("seniority"),
            lambda x: coalesce(mapping.getItem(lower(trim(x))), lower(trim(x)))
        )
    )

def normalize_all(df: DataFrame) -> DataFrame:
    df = normalize_seniority2(df)
    return df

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

df_justjoinit = spark.read.format("mongodb") \
    .option("database", "job_offers") \
    .option("collection", "offers_raw_justjoinit") \
    .schema(schema=justjoinit_schema) \
    .load().withColumn('service_name', lit('justjoinit'))

df_justjoinit.printSchema()
df_justjoinit.show(5, truncate=False)

# Czyszczenie
df_nofluffjobs_clean = transform_nofluffjobs(df_nofluffjobs)
df_solidjobs_clean = transform_solidjobs(df_solidjobs)
df_justjoinit_clean = transform_justjoinit(df_justjoinit)

df_nofluffjobs_clean.printSchema()
#df_nofluffjobs_clean.show(5, truncate=False)
df_solidjobs_clean.printSchema()
#df_solidjobs_clean.show(5, truncate=False)
df_justjoinit_clean.printSchema()
df_justjoinit.show(5, truncate=False)

df_all_clean = df_nofluffjobs_clean.unionByName(df_solidjobs_clean).unionByName(df_justjoinit_clean)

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



