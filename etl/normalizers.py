from pyspark.sql.functions import *

def normalize_seniority(df):
    mapping = create_map(
        lit("junior"), lit("junior"),
        lit("regular"), lit("mid"),
        lit("mid"), lit("mid"),
        lit("senior"), lit("senior"),
        lit("lead"), lit("lead")
    )
    return df.withColumn(
        "seniority_norm",
        when(col('seniority').isNotNull(),
        transform(
            col("seniority"),
            lambda x: coalesce(mapping.getItem(lower(trim(x))), lit(None))
        )).otherwise(lit(None))
    )

def normalize_all(df: DataFrame) -> DataFrame:
    df = normalize_seniority(df)
    return df