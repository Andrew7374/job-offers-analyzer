from pyspark.sql.functions import *
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    IntegerType,
    ArrayType,
    FloatType,
    BooleanType,
)

def transform_nofluffjobs(df: DataFrame) -> DataFrame:
    return df.select(
        col('service_name_sys'),
        col('_id'),
        col('id').alias('external_id'),
        col('title'),
        col('name').alias('company'),
        from_json(col('seniority'), ArrayType(StringType())).alias('seniority'),
    )

def transform_solidjobs(df: DataFrame) -> DataFrame:
    return df.select(
        col('service_name_sys'),
        to_timestamp("date_scraped_sys", "yyyyMMdd HH:mm:ss").alias("date_scraped_sys"),
        # col('page_sys'), - SKIP
        col('run_id_sys'),
        col('_id'),
        col('id').alias('external_id'),
        col('jobTitle').alias('title'),
        col('companyName').alias('company'),
        transform(col('requiredSkills'), lambda x: x["name"]).alias('skills_required'), # ignore skillType & skillLevel
        # skills_nice_to_have - MISSING
        transform(col('requiredLanguages'), lambda x: x["name"]).alias('languages'),  # ignore skillType & skillLevel
        array(col('remotePossible')).alias('workplace_type'),   # troche mi sie nie podoba, bo to sie odnosi do pracy zdalnej
        # i np mam wartosc: 'Mozliwa czesciowo' - musialbym pozniej w normalizers robic specjalne case dla solidjobs
        # chyba lepiej to tutaj tak z grubsza przemapowac
        array(struct(
            col("salaryRange.employmentType").alias("contract_type"),
            col("workload").alias("employment_type"),
            col("salaryRange.lowerBound").alias("salary_min"),
            col("salaryRange.upperBound").alias("salary_max"),
            col("salaryRange.currency").alias("currency"),
            col("salaryRange.salaryPeriod").alias("period")
        )).alias('salary_info'),
        array(col('experienceLevel')).alias('seniority'),
        # country - MISSING
        col('companyCity').alias('city'),
        col('companyAddress').alias('street'),
        col('officeLatitude').alias('latitude'),
        col('officeLongitude').alias('longitude'),
        # locations - MISSING
        to_timestamp("validFrom", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSXXX").alias("publication_date"),
        # refresh_date - MISSING
        to_timestamp("validTo", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSXXX").alias("expire_date"),
        # interview_online - MISSING
    )

def transform_justjoinit(df: DataFrame) -> DataFrame:
    return df.select(
        col('service_name_sys'),
        to_timestamp("date_scraped_sys", "yyyyMMdd HH:mm:ss").alias("date_scraped_sys"),
        # col('page_sys'), - SKIP
        col('run_id_sys'),
        col('_id'),
        col('guid').alias('external_id'),
        col('title'),
        col('companyName').alias('company'),
        from_json(col("requiredSkills"), ArrayType(StringType())).alias('skills_required'),
        from_json(col("niceToHaveSkills"), ArrayType(StringType())).alias('skills_nice_to_have'),
        col('languages'),   # do sprawdzenia jaki format
        array(col('workplaceType')).alias('workplace_type'),
        transform(col('employmentTypes'), lambda x: struct(
            x["type"].alias("contract_type"),
            col("workingTime").alias("employment_type"),
            x["from"].alias("salary_min"),
            x["to"].alias("salary_max"),
            x["currency"].alias("currency"),
            lit('monthly').alias('period')      # zalozenie, brak w danych
        )).alias('salary_info'),
        array(col('experienceLevel')).alias('seniority'),
        # country - MISSING
        col('city'),
        col('street'),
        col('latitude'),
        col('longitude'),
        transform(col('multilocation'), lambda x: struct(
            x["city"].alias("city"),
            x["street"].alias("street"),
            x["latitude"].alias("latitude"),
            x["longitude"].alias("longitude")
        )).alias('locations'),
        to_timestamp("publishedAt", "yyyy-MM-dd'T'HH:mm:ss.SSSX").alias("publication_date"),
        to_timestamp("lastPublishedAt", "yyyy-MM-dd'T'HH:mm:ss.SSSX").alias("refresh_date"),
        to_timestamp("expiredAt", "yyyy-MM-dd'T'HH:mm:ss.SSSX").alias("expire_date"),
        col('remoteInterview').alias('interview_online')
    )