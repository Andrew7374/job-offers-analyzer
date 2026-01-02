from pyspark.sql.functions import *
import yaml


def normalize_seniority(df):
    mapping = create_map(
        lit("junior"),
        lit("junior"),
        lit("regular"),
        lit("mid"),
        lit("mid"),
        lit("mid"),
        lit("senior"),
        lit("senior"),
        lit("lead"),
        lit("lead"),
    )
    return df.withColumn(
        "seniority_norm",
        when(
            col("seniority").isNotNull(),
            transform(
                col("seniority"),
                lambda x: coalesce(mapping.getItem(lower(trim(x))), lit("unmapped")),
            ),
        ).otherwise(lit(None)),
    )


def normalize_languages(df):
    # can be separate file with all languages
    mapping_lang = create_map(
        lit("polski"),
        lit("polish"),
        lit("pl"),
        lit("polish"),
        lit("angielski"),
        lit("english"),
        lit("en"),
        lit("english"),
        lit("niemiecki"),
        lit("german"),
        lit("de"),
        lit("german"),
        lit("hiszpański"),
        lit("spanish"),
        lit("es"),
        lit("spanish"),
        lit("francuski"),
        lit("french"),
        lit("fr"),
        lit("french"),
        lit("włoski"),
        lit("italian"),
        lit("it"),
        lit("italian"),
    )

    mapping_level = create_map(
        lit("expert"),
        lit("c1-c2"),
        lit("advanced"),
        lit("b1-b2"),
        lit("basic"),
        lit("a1-a2"),
        lit("nicetohave"),
        lit("nicetohave"),
        lit("c2"),
        lit("c2"),
        lit("c1"),
        lit("c1"),
        lit("b2"),
        lit("b2"),
        lit("b1"),
        lit("b1"),
        lit("a2"),
        lit("a2"),
        lit("a1"),
        lit("a1"),
    )
    df = df.withColumn(
        "languages_norm",
        when(
            (col("languages").isNotNull()) & (size(col("languages")) > 0),
            transform(
                col("languages"),
                lambda x: struct(
                    coalesce(
                        mapping_lang.getItem(lower(trim(x.getField("name")))),
                        lit(x.getField("name") + "_unmapped"),
                    ),
                    coalesce(
                        mapping_level.getItem(lower(trim(x.getField("level")))),
                        lit(x.getField("name") + "_unmapped"),
                    ),
                ),
            ),
        ).otherwise(lit(None)),
    )
    return df


def normalize_salary_info(df):
    mapping_contract_type = create_map(
        lit("b2b"),
        lit("B2B"),
        lit("permanent"),
        lit("UOP"),
        lit("umowa o pracę"),
        lit("UOP"),
        lit("umowa o staż"),
        lit("Umowa o staż"),
        lit("umowa zlecenie"),
        lit("Umowa zlecenie"),
    )

    mapping_employment_type = create_map(
        lit("full_time"),
        lit("Full time"),
        lit("full-time"),
        lit("Full time"),
        lit("100%"),
        lit("Full time"),
        lit("part_time"),
        lit("Part time"),
        lit("part-time"),
        lit("Part time"),
        lit("50%"),
        lit("Part time"),
    )

    mapping_period = create_map(
        lit("yearly"),
        lit("yearly"),
        lit("year"),
        lit("yearly"),
        lit("monthly"),
        lit("monthly"),
        lit("month"),
        lit("monthly"),
        lit("daily"),
        lit("daily"),
        lit("day"),
        lit("daily"),
        lit("hourly"),
        lit("hourly"),
        lit("hour"),
        lit("hourly"),
    )

    df = df.withColumn(
        "salary_info_norm",
        when(
            (col("salary_info").isNotNull()) & (size(col("salary_info")) > 0),
            transform(
                col("salary_info"),
                lambda x: struct(
                    coalesce(
                        mapping_contract_type.getItem(
                            lower(trim(x.getField("contract_type")))
                        ),
                        lit(x.getField("contract_type") + "_unmapped"),
                    ).alias("contract_type"),
                    coalesce(
                        mapping_employment_type.getItem(
                            lower(trim(x.getField("employment_type")))
                        ),
                        lit(x.getField("employment_type") + "_unmapped"),
                    ).alias("employment_type"),
                    x.getField("salary_min"),
                    x.getField("salary_max"),
                    upper(x.getField("currency")).alias("currency"),
                    coalesce(
                        mapping_period.getItem(lower(trim(x.getField("period")))),
                        (lit(None)),
                    ).alias("period"),
                ),
            ),
        ).otherwise(lit(None)),
    )
    return df


def normalize_skills(df):

    with open("skills_mapping_bez_lower.yaml", "r") as f:
        data_yaml = yaml.safe_load(f)

    mapping = create_map(
        *[x for k, v in data_yaml["skills_mapping"].items() for x in (lit(k), lit(v))]
    )

    return df.withColumn(
        "skills_required_norm",
        when(
            col("skills_required").isNotNull(),
            transform(
                col("skills_required"),
                lambda x: coalesce(
                    element_at(mapping, lower(trim(x))),
                    x,  # if not found, leave origin value
                ),
            ),
        ).otherwise(lit(None)),
    )


def normalize_all(df: DataFrame) -> DataFrame:
    df = normalize_seniority(df)
    df = normalize_languages(df)
    df = normalize_salary_info(df)
    df = normalize_skills(df)
    # normalize_workplace_type -> nie ma potrzeby, spojne wartosci
    # normalize_locations -> narazie brak, zobaczymy pozniej czy potrzebne
    return df
