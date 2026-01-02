from array import ArrayType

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
from pyspark.sql.functions import *


def enforce_schema(df, target_schema):
    for field in target_schema.fields:
        name = field.name
        dtype = field.dataType
        nullable = field.nullable

        if name in df.columns:
            df = df.withColumn(name, col(name).cast(dtype))
        else:
            # jeśli kolumny brak → dodaj pustą
            df = df.withColumn(name, lit(None).cast(dtype))
    return df.select([f.name for f in target_schema.fields])


# schemas - osobny plik

NOFLUFFJOBS_SCHEMA_LOCATION = StructType(
    [
        StructField(
            "places",
            ArrayType(
                StructType(
                    [
                        StructField(
                            "country",
                            StructType(
                                [
                                    StructField("code", StringType(), True),
                                    StructField("name", StringType(), True),
                                ]
                            ),
                            True,
                        ),
                        StructField("province", StringType(), True),
                        StructField("city", StringType(), True),
                        StructField("street", StringType(), True),
                        StructField("postalCode", StringType(), True),
                        StructField(
                            "geoLocation",
                            StructType(
                                [
                                    StructField("latitude", FloatType(), True),
                                    StructField("longitude", FloatType(), True),
                                ]
                            ),
                            True,
                        ),
                        StructField("url", StringType(), True),
                    ]
                )
            ),
            True,
        ),
        StructField("fullyRemote", BooleanType(), True),
        StructField("covidTimeRemotely", BooleanType(), True),
        StructField("hybridDesc", StringType(), True),
    ]
)

NOFLUFFJOBS_SCHEMA_SALARY = StructType(
    [
        StructField("from", FloatType(), True),
        StructField("to", FloatType(), True),
        StructField("type", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("disclosedAt", StringType(), True),
        StructField("flexibleUpperBound", BooleanType(), True),
    ]
)

NOFLUFFJOBS_SCHEMA_TILES = StructType(
    [
        StructField(
            "values",
            ArrayType(
                StructType(
                    [
                        StructField("value", StringType(), True),
                        StructField("type", StringType(), True),
                    ]
                )
            ),
            True,
        )
    ]
)

NOFLUFFJOBS_SCHEMA = StructType(
    [
        StructField("_id", StringType(), True),
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),  # company
        StructField("location", NOFLUFFJOBS_SCHEMA_LOCATION, True),
        StructField("posted", StringType(), True),  # timestamp later
        StructField("renewed", StringType(), True),  # timestamp later
        StructField("title", StringType(), True),
        # logo - SKIP
        # category - SKIP
        StructField("seniority", StringType(), True),
        # url - SKIP
        # regions - SKIP
        # fullyRemote - SKIP (mam ta informacje w 'location')
        StructField("salary", NOFLUFFJOBS_SCHEMA_SALARY, True),
        # flavors - SKIP
        # topInSearch - SKIP
        # highlighted - SKIP
        # help4Ua - SKIP
        StructField("reference", StringType(), True),
        # searchBoost - SKIP
        StructField("onlineInterviewAvailable", BooleanType(), True),
        StructField("tiles", NOFLUFFJOBS_SCHEMA_TILES, True),
        StructField("date_scraped_sys", StringType(), True),  # cast to timestamp later
        StructField("page_sys", IntegerType(), True),
        StructField("run_id_sys", StringType(), True),
    ]
)

SOLIDJOBS_SCHEMA_SALARY_RANGE = StructType(
    [
        StructField("lowerBound", FloatType(), True),
        StructField("upperBound", FloatType(), True),
        StructField("currency", StringType(), True),
        StructField("employmentType", StringType(), True),
        StructField("salaryPeriod", StringType(), True),
    ]
)

SOLIDJOBS_SCHEMA_SKILLS = ArrayType(
    StructType(
        [
            StructField("name", StringType(), True),
            StructField("skillType", StringType(), True),
            StructField("skillLevel", StringType(), True),
        ]
    )
)
SOLIDJOBS_SCHEMA_LANGUAGES = SOLIDJOBS_SCHEMA_SKILLS

SOLIDJOBS_SCHEMA = StructType(
    [
        StructField("_id", StringType(), True),
        StructField("id", StringType(), True),
        # jobOfferKey - SKIP
        # division - SKIP
        # mainCategory - SKIP
        # subCategory - SKIP
        StructField("jobTitle", StringType(), True),
        StructField("experienceLevel", StringType(), True),
        # minimalExperienceInField - SKIP
        StructField("salaryRange", SOLIDJOBS_SCHEMA_SALARY_RANGE, True),
        # normalizedSalaryRange - SKIP
        # isSalaryNormalized - SKIP
        StructField("secondarySalaryRange", SOLIDJOBS_SCHEMA_SALARY_RANGE, True),
        StructField("workload", StringType(), True),
        StructField("remotePossible", StringType(), True),
        StructField("requiredSkills", SOLIDJOBS_SCHEMA_SKILLS, True),
        StructField("requiredLanguages", SOLIDJOBS_SCHEMA_LANGUAGES, True),
        StructField("validFrom", StringType(), True),  # cast to timestamp later
        StructField("validTo", StringType(), True),  # cast to timestamp later
        StructField("companyName", StringType(), True),
        StructField("companyAddress", StringType(), True),
        StructField("companyCity", StringType(), True),
        # companyLogoUrl - SKIP
        # jobOfferUrl - SKIP
        # jobOfferShortUrl - SKIP
        StructField("officeLatitude", FloatType(), True),
        StructField("officeLongitude", FloatType(), True),
        # isPremium - SKIP
        StructField("date_scraped_sys", StringType(), True),  # cast to timestamp later
        StructField("page_sys", IntegerType(), True),
        StructField("run_id_sys", StringType(), True),
    ]
)

JUSTJOINIT_SCHEMA_LANG = StructType(
    [StructField("code", StringType()), StructField("level", StringType())]
)

JUSTJOINIT_SCHEMA_EMPLOYMENT_TYPES = StructType(
    [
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
    ]
)

JUSTJOINIT_SCHEMA_MULTILOCATION = StructType(
    [
        StructField("city", StringType()),
        StructField("slug", StringType()),
        StructField("street", StringType()),
        StructField("latitude", StringType()),
        StructField("longitude", StringType()),
    ]
)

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
        StructField(
            "employmentTypes", ArrayType(JUSTJOINIT_SCHEMA_EMPLOYMENT_TYPES), True
        ),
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
        StructField("lastPublishedAt", StringType(), True),  # cast to timestamp later
        StructField("expiredAt", StringType(), True),  # cast to timestamp later
        StructField("openToHireUkrainians", BooleanType(), True),
        StructField("languages", ArrayType(JUSTJOINIT_SCHEMA_LANG), True),
        # "applyMethod" - SKIP
        # "isSuperOffer" - SKIP
        # "promotedPosition" - SKIP
        # "promotedKeyFilters" - SKIP
        StructField("date_scraped_sys", StringType(), True),  # cast to timestamp later
        StructField("page_sys", IntegerType(), True),
        StructField("run_id_sys", StringType(), True),
    ]
)

TARGET_SCHEMA_SALARY_INFO = ArrayType(
    StructType(
        [
            StructField("contract_type", StringType(), True),  # b2b/uop
            StructField("employment_type", StringType(), True),  # full_time/part_time
            StructField("salary_min", FloatType(), True),
            StructField("salary_max", FloatType(), True),
            StructField("currency", StringType(), True),
            StructField("period", StringType(), True),
        ]
    )
)

TARGET_SCHEMA_LOCATIONS = ArrayType(
    StructType(
        [
            # StructField("country", StringType(), True),
            StructField("city", StringType(), True),
            StructField("street", StringType(), True),
            StructField("latitude", FloatType(), True),
            StructField("longitude", FloatType(), True),
        ]
    )
)

TARGET_SCHEMA_LANGUAGES = ArrayType(
    StructType(
        [
            StructField("name", StringType(), True),  # english, german etc
            StructField("level", StringType(), True),  # a1, c2 etc
        ]
    )
)


TARGET_SCHEMA = StructType(
    [
        StructField("service_name_sys", StringType(), False),  # podczas scrape
        StructField("date_scraped_sys", TimestampType(), True),  # podczas scrape
        # StructField("page_sys", IntegerType(), True),               # niepotrzebne pozniej
        StructField("run_id_sys", StringType(), True),  # podczas scrape
        StructField("_id", StringType(), False),  # pole mongo
        StructField("external_id", StringType(), False),
        StructField("parent_id", StringType(), False),
        StructField("title", StringType(), False),
        StructField("company", StringType(), False),
        StructField("skills_required", ArrayType(StringType()), True),
        StructField("skills_nice_to_have", ArrayType(StringType()), True),
        StructField("languages", TARGET_SCHEMA_LANGUAGES, True),
        StructField("workplace_type", ArrayType(StringType()), True),
        StructField("salary_info", TARGET_SCHEMA_SALARY_INFO, True),
        StructField(
            "seniority", ArrayType(StringType()), True
        ),  # can be array [junior, mid]
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("street", StringType(), True),  # niepotrzebne?
        StructField("latitude", FloatType(), True),
        StructField("longitude", FloatType(), True),
        StructField("locations", TARGET_SCHEMA_LOCATIONS, True),
        StructField("publication_date", TimestampType(), True),
        StructField("refresh_date", TimestampType(), True),
        StructField("expire_date", TimestampType(), True),
        StructField("interview_online", BooleanType(), True),
    ]
)
