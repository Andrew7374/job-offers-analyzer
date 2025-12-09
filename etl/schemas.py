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

# schemas - osobny plik
NOFLUFFJOBS_SCHEMA = StructType(
    [
        StructField("_id", StringType(), True),
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),  # company
        StructField("title", StringType(), True),
        StructField("seniority", StringType(), True),
    ]
)

SOLIDJOBS_SCHEMA = StructType(
    [
        StructField("_id", StringType(), True),
        StructField("id", StringType(), True),
        StructField("companyName", StringType(), True),
        StructField("jobTitle", StringType(), True),
        StructField("experienceLevel", StringType(), True),
    ]
)

JUSTJOINIT_SCHEMA_LANG = StructType([
            StructField("code", StringType()),
            StructField("level", StringType())
        ])

JUSTJOINIT_SCHEMA_EMPLOYMENT_TYPES = StructType([
            StructField("from", StringType()),
            StructField("to", StringType()),
            StructField("currency", StringType()),
            StructField("type", StringType()),
            StructField("unit", StringType()),
            StructField("gross", StringType()),
            StructField("fromChf", StringType()),
            StructField("fromEur", StringType()),
            StructField("fromGbp", StringType()),
            StructField("fromPln", StringType()),
            StructField("fromUsd", StringType()),
            StructField("toChf", StringType()),
            StructField("toEur", StringType()),
            StructField("toGbp", StringType()),
            StructField("toPln", StringType()),
            StructField("toUsd", StringType()),
        ])

JUSTJOINIT_SCHEMA_MULTILOCATION = StructType([
            StructField("city", StringType()),
            StructField("slug", StringType()),
            StructField("street", StringType()),
            StructField("latitude", StringType()),
            StructField("longitude", StringType())
        ])

JUSTJOINIT_SCHEMA = StructType(
    [
        StructField("_id", StringType(), True),
        StructField("guid", StringType(), True),
        # "slug" - SKIP
        StructField("title", StringType(), True),
        StructField("requiredSkills", StringType(), True),
        StructField("niceToHaveSkills", StringType(), True),
        StructField("workplaceType", StringType(), True),
        StructField("workingTime", StringType(), True),
        StructField("experienceLevel", StringType(), True),
        StructField("employmentTypes", ArrayType(JUSTJOINIT_SCHEMA_EMPLOYMENT_TYPES), True),
        # "category_id" - SKIP
        StructField("multilocation", ArrayType(JUSTJOINIT_SCHEMA_MULTILOCATION), True),
        StructField("city", StringType(), True),
        StructField("street", StringType(), True),
        StructField("latitude", FloatType(), True),
        StructField("longitude", FloatType(), True),
        StructField("remoteInterview", BooleanType(), True),
        StructField("companyName", StringType(), True),
        # "companyLogoThumbUrl" - SKIP
        StructField("publishedAt", StringType(), True),  # cast to timestamp later
        StructField("lastPublishedAt", StringType(), True), # cast to timestamp later
        StructField("expiredAt", StringType(), True), # cast to timestamp later
        StructField("openToHireUkrainians", BooleanType(), True),
        StructField("languages", ArrayType(JUSTJOINIT_SCHEMA_LANG), True),
        # "applyMethod" - SKIP
        # "isSuperOffer" - SKIP
        # "promotedPosition" - SKIP
        # "promotedKeyFilters" - SKIP
        StructField("date_scraped_sys", StringType(), True), # cast to timestamp later
        StructField("page_sys", IntegerType(), True),
        StructField("run_id_sys", StringType(), True),
    ]
)

TARGET_SCHEMA = StructType(
    [
        StructField("service_name_sys", StringType(), False),       # podczas scrape
        StructField("date_scraped_sys", TimestampType(), True),     # podczas scrape
        StructField("page_sys", IntegerType(), True),               # podczas scrape
        StructField("run_id_sys", StringType(), True),              # podczas scrape
        StructField("_id", IntegerType(), False),                   # pole mongo
        StructField("external_id", StringType(), False),
        StructField("title", StringType(), False),
        StructField("company", StringType(), False),
        StructField("skills_required", ArrayType(StringType()), True),
        StructField("skills_nice_to_have", ArrayType(StringType()), True),
        StructField("languages", ArrayType(StringType()), True),
        StructField("workplace_type", StringType(), True),  # can be array
        StructField("employment_type", StringType(), True),  # part_time/full_time
        StructField("contract_type", StringType(), True),  # contract(uop)/b2b
        StructField(
            "seniority", ArrayType(StringType()), True
        ),  # can be array [junior, mid]
        StructField("salary_min", FloatType(), True),
        StructField("salary_max", FloatType(), True),
        StructField("currency", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("street", StringType(), True),  # niepotrzebne?
        StructField("latitude", FloatType(), True),
        StructField("longitude", FloatType(), True),
        StructField(
            "locations", ArrayType(StringType()), True
        ),  # oferta posiada opcje kilku lokacji, bedzie sie duplikowac na mapie
        StructField("publication_date", TimestampType(), True),
        StructField("refresh_date", TimestampType(), True),
        StructField("expire_date", TimestampType(), True),
        StructField("interview_online", BooleanType(), True),
    ]
)
