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
            lambda x: coalesce(mapping.getItem(lower(trim(x))), lit('unmapped'))
        )).otherwise(lit(None))
    )

def normalize_languages(df):
    # mozna zrobic osobny plik .json() ze wszystkimi jezykami
    mapping_lang = create_map(
        lit("polski"), lit("polski"),
        lit("pl"), lit("polski"),
        lit("angielski"), lit("angielski"),
        lit("en"), lit("angielski"),
        lit("niemiecki"), lit("niemiecki"),
        lit("de"), lit("niemiecki"),
        lit("hiszpański"), lit("hiszpański"),
        lit("es"), lit("hiszpański"),
        lit("francuski"), lit("francuski"),
        lit("fr"), lit("francuski"),
        lit("włoski"), lit("włoski"),
        lit("it"), lit("włoski")
    )

    mapping_level = create_map(
        lit("expert"), lit("c1-c2"),
        lit("advanced"), lit("b1-b2"),
        lit("basic"), lit("a1-a2"),
        lit("nicetohave"), lit("nicetohave"),
        lit("c2"), lit("c2"),
        lit("c1"), lit("c1"),
        lit("b2"), lit("b2"),
        lit("b1"), lit("b1"),
        lit("a2"), lit("a2"),
        lit("a1"), lit("a1"),
    )
    df = df.withColumn(
        "languages_norm",
        when((col('languages').isNotNull()) & (size(col('languages')) > 0),
        transform(
            col("languages"),
            lambda x:
                struct(
                    coalesce(mapping_lang.getItem(lower(trim(x.getField('name')))), lit(x.getField('name') + '_unmapped')),
                    coalesce(mapping_level.getItem(lower(trim(x.getField('level')))), lit(x.getField('name') + '_unmapped'))
                )))
        .otherwise(lit(None)))
    return df

def normalize_salary_info(df):
    mapping_contract_type = create_map(
        lit("b2b"), lit("b2b"),
        lit("permanent"), lit("uop"),
        lit("umowa o pracę"), lit("uop"),
        lit("umowa o staż"), lit("umowa o staż"),
        lit("umowa zlecenie"), lit("umowa zlecenie")
    )

    mapping_employment_type = create_map(
        lit("full_time"), lit("pełny etat"),
        lit("full-time"), lit("pełny etat"),
        lit("100%"), lit("pełny etat"),
        lit("part_time"), lit("część etatu"),
        lit("part-time"), lit("część etatu"),
        lit("50%"), lit("część etatu")
    )

    mapping_period = create_map(
        lit("yearly"), lit("rocznie"),
        lit("year"), lit("rocznie"),
        lit("monthly"), lit("miesięcznie"),
        lit("month"), lit("miesięcznie"),
        lit("daily"), lit("dziennie"),
        lit("day"), lit("dziennie"),
        lit("hourly"), lit("na godzinę"),
        lit("hour"), lit("na godzinę"),
    )

    df = df.withColumn(
        "salary_info_norm",
        when((col('salary_info').isNotNull()) & (size(col('salary_info')) > 0),
        transform(
            col("salary_info"),
            lambda x:
                struct(
                    coalesce(mapping_contract_type.getItem(lower(trim(x.getField('contract_type')))), lit(x.getField('contract_type') + '_unmapped')),
                    coalesce(mapping_employment_type.getItem(lower(trim(x.getField('employment_type')))), lit(x.getField('employment_type') + '_unmapped')),
                    x.getField('salary_min'),
                    x.getField('salary_max'),
                    upper(x.getField('currency')),
                    #coalesce(mapping_period.getItem(lower(trim(x.getField('period')))), lit(None))
                    coalesce(mapping_period.getItem(lower(trim(x.getField('period')))),
                             when(x.getField('salary_min') <= 400, lit('na godzinę')).
                             when(x.getField('salary_min') <= 3200, lit('dziennie')).
                             when(x.getField('salary_min') <= 50000, lit('miesięcznie')).
                             when(x.getField('salary_min') > 50000, lit('rocznie')).
                             otherwise(lit(None)))
                )))
        .otherwise(lit(None)))
    return df

def normalize_all(df: DataFrame) -> DataFrame:
    df = normalize_seniority(df)
    df = normalize_languages(df)
    df = normalize_salary_info(df)
    # normalize_workplace_type -> nie ma potrzeby, spojne wartosci
    # normalize_locations -> narazie brak, zobaczymy pozniej czy potrzebne
    return df

