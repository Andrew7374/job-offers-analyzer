from pyspark.sql import SparkSession
import os
from schemas import *
from normalizers import *
from transformations import *

# =========================
# 1. Konfiguracja środowiska
# =========================
os.environ['HADOOP_HOME'] = r"D:\hadoop"
os.environ['hadoop.home.dir'] = r"D:\hadoop"

# Inicjalizacja SparkSession z konektorem MongoDB
spark = SparkSession.builder \
    .appName("job-offers-analyzer") \
    .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.2.0") \
    .config("spark.mongodb.read.connection.uri", "mongodb://admin:secret@localhost:27017") \
    .getOrCreate()

# =========================
# 2. Extract – pobranie danych z MongoDB
# =========================
df_nofluffjobs = spark.read.format("mongodb") \
    .option("database", "job_offers") \
    .option("collection", "offers_raw_nofluffjobs") \
    .schema(schema=NOFLUFFJOBS_SCHEMA) \
    .load().withColumn('service_name_sys', lit('nofluffjobs'))

df_solidjobs = spark.read.format("mongodb") \
    .option("database", "job_offers") \
    .option("collection", "offers_raw_solidjobs") \
    .schema(schema=SOLIDJOBS_SCHEMA) \
    .load().withColumn('service_name_sys', lit('solidjobs'))

df_justjoinit = spark.read.format("mongodb") \
    .option("database", "job_offers") \
    .option("collection", "offers_raw_justjoinit") \
    .schema(schema=JUSTJOINIT_SCHEMA) \
    .load().withColumn('service_name_sys', lit('justjoinit'))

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
df_all_clean = df_nofluffjobs_enforced \
    .unionByName(df_solidjobs_enforced, allowMissingColumns=True) \
    .unionByName(df_justjoinit_enforced, allowMissingColumns=True)
df_all_clean_enforced = df_justjoinit_enforced.unionByName(df_solidjobs_enforced, True).unionByName(df_nofluffjobs_enforced, True)

df_all_clean_enforced.printSchema()
df_all_clean_enforced.sample(fraction=0.05).show(100, False)

# =========================
# 5. Normalize – ujednolicenie formatów (skills, remote, salary)
# =========================
df_all_normalized = normalize_all(df_all_clean)

# =========================
# 6. Load – zapis danych do formatu dla Power BI
# =========================
# df_all_normalized.write.format("parquet") \
#     .mode("overwrite") \
#     .save("output/job_offers_clean")

# =========================
# 7. (Opcjonalnie) Sample – podgląd danych
# =========================
df_all_normalized.sample(fraction=0.05).show(100, truncate=False)


# =========================
# 8. (Opcjonalnie) Analityka - osobny plik
# =========================

#todo gpt sugerowal zrobic osobny plik spark_analytics.py, ktory bedzie bral dane z tego parqueta i tworzyl
#czesc agregacji (tych kosztownych) tutaj i wyniki wrzucal - no wlasnie - moze do tabel SQL po drodze?
# i wtedy powerBI czyta sobie plik parquet i ma calosc do prostych analiz + te bardziej somplikowane, bierze
# gotowe dane z SQL i tylko robi warstwe prezentacyjna

print('Ilość ofert per serwis oraz łącznie')
df_grouped = df_all_normalized.groupBy('service_name_sys').count()
df_total = df_all_normalized.select(count("*").alias("count")).withColumn("service_name_sys", lit("count_total"))
df_result = df_grouped.unionByName(df_total)
df_result.show(n=10, truncate=False)

print('Ilości ofert per tryb pracy (zdalna, stacjonarna, hybrydowa)')
df_all_normalized.groupBy('workplace_type').count().show(n=10, truncate=False)



# Agregacje - pomysly

##   0. ilosci ofert per serwis
#   1. min/max/srednie zarobki w zaleznosci od lokalizacji
#   2. wykres zarobki, a umiejetnosci + popularnosc umiejetnosci na stanowiskach z obszaru 'Data'
#   3. wykres zarobki, a seniority
##   4. stosunek ilosci ofert remote/stacjonarnie/hybrid
#   5. ktore firmy placa najwiecej? ktore firmy maja najwiecej ofert?
#   6. interaktywna mapa - mam dane lokalizacyjne
#   7. mozna sprobowac tez zrobic cos z opisami firm, np parsowac umiejetnosci stamtad do innej kolumny - nie
#   wszystkie skillsy sa w ogloszeniu w sekcji 'skills', czesto dodatkowe sa tam wrzucane

# todo next time
# 1. przemyslec architekture i gdzie robic agregacje
# pomysl1: najbardziej kozstowne agregacje w sparku, wyniki do plikow/tabeli SQL -> powerBI czyta gotowe wynikowe pliki/tabele i robi tylko wykres
# + dodatkowo powerBI czyta finalny plik .parquet i proste agregacje robi po swojej stronie
# pomysl2: wszystkie agregacje w powerBI, spark zapisuje do pliku/tabeli df_normalized



