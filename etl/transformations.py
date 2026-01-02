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
    NullType,
)


def transform_nofluffjobs(df: DataFrame) -> DataFrame:
    df = df.select(
        col("service_name_sys"),
        to_timestamp("date_scraped_sys", "yyyyMMdd HH:mm:ss").alias("date_scraped_sys"),
        # col('page_sys'), - SKIP
        col("run_id_sys"),
        col("_id"),
        col("id").alias(
            "external_id"
        ),  # id refers to the same offer, but with different location
        col("reference").alias("parent_id"),  # reference is unique across all offers
        col("title"),
        col("name").alias("company"),
        transform(
            filter(col("tiles.values"), lambda x: x["type"] == "requirement"),
            lambda x: x["value"],
        ).alias("skills_required"),
        # skills_nice_to_have - MISSING
        # languages - MISSING
        when(col("location.fullyRemote") == False, array(lit("office")))
        .otherwise(array(lit("remote")))
        .alias("workplace_type"),  # na podstawie places[]
        array(
            struct(
                col("salary.type").alias("contract_type"),
                lit(None).alias("employment_type"),  # zalozenie
                when(
                    col("salary").getField("from").isNotNull(),
                    col("salary").getField("from"),
                )
                .otherwise(lit(None))
                .alias("salary_min"),
                when(
                    col("salary").getField("to").isNotNull(),
                    col("salary").getField("from"),
                )
                .otherwise(lit(None))
                .alias("salary_max"),
                col("salary.currency").alias("currency"),
                lit(None).alias("period"),  # zalozenie
            )
        ).alias("salary_info"),
        from_json(col("seniority"), ArrayType(StringType())).alias("seniority"),
        # country - MISSING
        # city - location many places
        # street -
        # latitude
        # longitude
        col("location"),  # locations -> mapowanie w nastepnym kroku
        from_unixtime(lit(col("posted") / 1000)).alias("publication_date"),
        from_unixtime(lit(col("renewed") / 1000)).alias("refresh_date"),
        # expire_date - MISSING
        col("onlineInterviewAvailable").alias("interview_online"),
    )

    df = transform_nofluffjobs_locations(df)
    df.drop("location")

    return df


def transform_nofluffjobs_locations(df: DataFrame) -> DataFrame:
    VOIVODESHIP_TO_CAPITAL = {
        "lower-silesian": "Wrocław",
        "subcarpathian": "Rzeszów",
        "lodz": "Łódź",
        "masovian": "Warszawa",
        "greater-poland": "Poznań",
        "lesser-poland": "Kraków",
        "pomeranian": "Gdańsk",
        "west-pomeranian": "Szczecin",
        "lubusz": "Gorzów Wielkopolski",  # formalnie też Zielona Góra
        "opole": "Opole",
        "podlaskie": "Białystok",
        "kuyavian-pomeranian": "Bydgoszcz",  # formalnie też Toruń
        "lublin": "Lublin",
        "holy-cross": "Kielce",
        "warmian-masurian": "Olsztyn",
        "silesian": "Katowice",
    }

    mapping_expr = create_map(
        [lit(x) for kv in VOIVODESHIP_TO_CAPITAL.items() for x in kv]
    )

    return df.withColumn(
        "locations",
        transform(
            filter(
                col("location").getField("places"),
                lambda x: x["city"].isNull() | (x["city"] != "Remote"),
            ),
            lambda x: struct(
                when(x["city"].isNotNull(), x["city"])
                .otherwise(mapping_expr.getItem(x["province"]))
                .alias("city"),
                x["street"].alias("street"),
                x["geoLocation"]["latitude"].cast("float").alias("latitude"),
                x["geoLocation"]["longitude"].cast("float").alias("longitude"),
            ),
        ),
    )


def transform_solidjobs_remote_possible(column_name):
    """
    Funkcja zwraca kolumnę workplace_type na podstawie wartości remotePossible.
    Jeśli pojawi się nieznana wartość -> zwraca pustą listę.
    """
    return (
        when(col(column_name) == "Brak", array(lit("office")))
        .when(col(column_name) == "Możliwa w całości", array(lit("remote")))
        .when(
            col(column_name) == "Dowolnie",
            array(lit("remote"), lit("office"), lit("hybrid")),
        )
        .when(
            col(column_name) == "Stacjonarnie lub zdalnie",
            array(lit("office"), lit("remote")),
        )
        .when(col(column_name) == "W całości", array(lit("remote")))
        .when(col(column_name) == "Hybrydowo", array(lit("hybrid")))
        .when(col(column_name) == "Możliwa częściowo", array(lit("hybrid")))
        .otherwise(array())
    )


def transform_solidjobs(df: DataFrame) -> DataFrame:
    return df.select(
        col("service_name_sys"),
        to_timestamp("date_scraped_sys", "yyyyMMdd HH:mm:ss").alias("date_scraped_sys"),
        # col('page_sys'), - SKIP
        col("run_id_sys"),
        col("_id"),
        col("id").alias("external_id"),  # each id refers to unique offer
        col("id").alias("parent_id"),
        col("jobTitle").alias("title"),
        col("companyName").alias("company"),
        transform(col("requiredSkills"), lambda x: x["name"]).alias(
            "skills_required"
        ),  # ignore skillType & skillLevel
        # skills_nice_to_have - MISSING
        transform(
            col("requiredLanguages"),
            lambda x: struct(x["name"].alias("name"), x["skillLevel"].alias("level")),
        ).alias("languages"),
        transform_solidjobs_remote_possible("remotePossible").alias("workplace_type"),
        array(
            struct(
                col("salaryRange.employmentType").alias("contract_type"),
                col("workload").alias("employment_type"),
                col("salaryRange.lowerBound").alias("salary_min"),
                col("salaryRange.upperBound").alias("salary_max"),
                col("salaryRange.currency").alias("currency"),
                col("salaryRange.salaryPeriod").alias("period"),
            )
        ).alias("salary_info"),
        array(col("experienceLevel")).alias("seniority"),
        # country - MISSING
        col("companyCity").alias("city"),
        col("companyAddress").alias("street"),
        col("officeLatitude").alias("latitude"),
        col("officeLongitude").alias("longitude"),
        # locations - MISSING
        to_timestamp("validFrom", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSXXX").alias(
            "publication_date"
        ),
        # refresh_date - MISSING
        to_timestamp("validTo", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSXXX").alias(
            "expire_date"
        ),
        # interview_online - MISSING
    )


def transform_justjoinit(df: DataFrame) -> DataFrame:
    return df.select(
        col("service_name_sys"),
        to_timestamp("date_scraped_sys", "yyyyMMdd HH:mm:ss").alias("date_scraped_sys"),
        # col('page_sys'), - SKIP
        col("run_id_sys"),
        col("_id"),
        col("guid").alias("external_id"),  # each guid refers to unique offer
        col("guid").alias("parent_id"),
        col("title"),
        col("companyName").alias("company"),
        from_json(col("requiredSkills"), ArrayType(StringType())).alias(
            "skills_required"
        ),
        from_json(col("niceToHaveSkills"), ArrayType(StringType())).alias(
            "skills_nice_to_have"
        ),
        transform(
            col("languages"),
            lambda x: struct(x["code"].alias("name"), x["level"].alias("level")),
        ).alias("languages"),
        array(col("workplaceType")).alias("workplace_type"),
        transform(
            col("employmentTypes"),
            lambda x: struct(
                x["type"].alias("contract_type"),
                col("workingTime").alias("employment_type"),
                x["from"].alias("salary_min"),
                x["to"].alias("salary_max"),
                x["currency"].alias("currency"),
                lit(None).alias("period"),
            ),
        ).alias("salary_info"),
        array(col("experienceLevel")).alias("seniority"),
        # country - MISSING
        col("city"),
        col("street"),
        col("latitude"),
        col("longitude"),
        transform(
            col("multilocation"),
            lambda x: struct(
                x["city"].alias("city"),
                x["street"].alias("street"),
                x["latitude"].alias("latitude"),
                x["longitude"].alias("longitude"),
            ),
        ).alias("locations"),
        to_timestamp("publishedAt", "yyyy-MM-dd'T'HH:mm:ss.SSSX").alias(
            "publication_date"
        ),
        to_timestamp("lastPublishedAt", "yyyy-MM-dd'T'HH:mm:ss.SSSX").alias(
            "refresh_date"
        ),
        to_timestamp("expiredAt", "yyyy-MM-dd'T'HH:mm:ss.SSSX").alias("expire_date"),
        col("remoteInterview").alias("interview_online"),
    )
