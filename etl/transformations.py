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

#todo nazewnictwo mi sie tutaj niepodoba, to bardziej 'naming' albo 'mapping'

# funkcje transform - osobny plik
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
        col('_id'),
        col('id').alias('external_id'),
        col('jobTitle').alias('title'),
        col('companyName').alias('company'),
        array(col('experienceLevel')).alias('seniority'),

    )

def transform_justjoinit(df: DataFrame) -> DataFrame:
    #todo 1. tu powinny dziac sie 2 rzeczy: a) mapowanie nazw ze zrodla do targetu
    # b) transformacje po drodze -> np zamiana stringa, ktory wyglada jak lista na array
    # dodatkowo, tu powinienem zrobic logike przepisywania wartosci z employmentTypes na salary
    # i obsluge pol z datami
    return df.select(
        col('service_name_sys'),
        col('date_scraped_sys'),
        # col('page_sys'), - SKIP
        col('run_id_sys'),
        col('_id'),
        col('guid').alias('external_id'),
        col('title'),
        col('companyName').alias('company'),
        array(col('requiredSkills')).alias('skills_required'),
        array(col('niceToHaveSkills')).alias('skills_nice_to_have'),
        col('languages'),
        col('workplaceType').alias('workplace_type'),
        col('employmentTypes').alias('employment_type'),    # todo zrobic mapping na salary, obecnie to jest zle, bo robie alias tak jakby dane pod spodem sie zgadzaly
        # contract_type - MISSING
        array(col('experienceLevel')).alias('seniority'),
        # salary_min - info in EmploymentTypes
        # salary_max - info in EmploymentTypes
        # currency - info in EmploymentTypes
        # country - MISSING
        col('city'),
        col('street'),
        col('latitude'),
        col('longitude'),
        col('multilocation').alias('locations'),        # todo generalnie sie zgadza, ale drop na 'slug' - nie uzywam
        col('publishedAt').alias('publication_date'),   # todo zrobic cast na timestamp
        col('lastPublishedAt').alias('refresh_date'),   # todo zrobic cast na timestamp
        col('expiredAt').alias('expire_date'),          # todo zrobic cast na timestamp
        col('remoteInterview').alias('interview_online')
    )