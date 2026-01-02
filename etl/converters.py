from pyspark.sql.functions import col, when, lit, struct, transform, size, coalesce


def convert_salary_to_monthly(df):
    HOURS_PER_MONTH = 168
    DAYS_PER_MONTH = 21
    MONTHS_PER_YEAR = 12

    EMPLOYMENT_MULTIPLIERS = {"Full time": 1.0, "Part time": 0.5}

    df_assumptions = df.withColumn(
        "salary_info_final",
        when(
            (col("salary_info_norm").isNotNull()) & (size(col("salary_info_norm")) > 0),
            transform(
                col("salary_info_norm"),
                lambda x: struct(
                    x.getField("contract_type").alias("contract_type"),
                    # x.getField('employment_type'),
                    when(
                        x.getField("employment_type").isNull()
                        & x.getField("salary_min").isNotNull()
                        & x.getField("salary_max").isNotNull(),
                        lit("Full time"),
                    )
                    .otherwise(x.getField("employment_type"))
                    .alias("employment_type"),
                    x.getField("salary_min").alias("salary_min"),
                    x.getField("salary_max").alias("salary_max"),
                    x.getField("currency").alias("currency"),
                    coalesce(
                        when(
                            x.getField("period").isNull(),
                            (
                                when(x.getField("salary_min") <= 400, lit("hourly"))
                                .when(x.getField("salary_min") <= 3200, lit("daily"))
                                .when(x.getField("salary_min") <= 50000, lit("monthly"))
                                .when(x.getField("salary_min") > 50000, lit("yearly"))
                                .otherwise(lit(None))
                            ),
                        ).otherwise(x.getField("period"))
                    ).alias("period"),
                ),
            ),
        ).otherwise(lit(None)),
    )

    # calculated to monthly
    df_salary_info_final = df_assumptions.withColumn(
        "salary_info_final",
        transform(
            col("salary_info_final"),
            lambda x: struct(
                x.contract_type.alias("contract_type"),
                x.employment_type.alias("employment_type"),
                # MIN
                (
                    when(x.period == "hourly", x.salary_min * HOURS_PER_MONTH)
                    .when(x.period == "daily", x.salary_min * DAYS_PER_MONTH)
                    .when(x.period == "yearly", x.salary_min / MONTHS_PER_YEAR)
                    .otherwise(x.salary_min)
                    * when(
                        x.employment_type == "Full time",
                        lit(EMPLOYMENT_MULTIPLIERS["Full time"]),
                    )
                    .when(
                        x.employment_type == "Part time",
                        lit(EMPLOYMENT_MULTIPLIERS["Part time"]),
                    )
                    .otherwise(lit(1.0))
                ).alias("salary_min_monthly"),
                # MAX
                (
                    when(x.period == "hourly", x.salary_max * HOURS_PER_MONTH)
                    .when(x.period == "daily", x.salary_max * DAYS_PER_MONTH)
                    .when(x.period == "yearly", x.salary_max / MONTHS_PER_YEAR)
                    .otherwise(x.salary_max)
                    * when(
                        x.employment_type == "Full time",
                        lit(EMPLOYMENT_MULTIPLIERS["Full time"]),
                    )
                    .when(
                        x.employment_type == "Part time",
                        lit(EMPLOYMENT_MULTIPLIERS["Part time"]),
                    )
                    .otherwise(lit(1.0))
                ).alias("salary_max_monthly"),
                x.currency.alias("currency"),
                lit("monthly").alias("normalized_period"),
            ),
        ),
    )
    return df_salary_info_final
