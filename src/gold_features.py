"""Build gold feature tables for research and modeling.

gold.county_drought_weekly_features : weekly county drought features (rolling DSCI, soil, monthly precip)
gold.county_crop_season_features    : county-year yield, trailing-mean anomaly and Apr-Sep season conditions
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import fq, get_spark, log, run_dq
from silver_transform import write_table

SEASON_START_MONTH = 4  # April
SEASON_END_MONTH = 9    # September


def soil_by_county(spark) -> DataFrame:
    return (
        spark.table(fq("silver", "soil_county"))
        .filter(F.col("county_fips").isNotNull())
        .groupBy("county_fips")
        .agg(F.avg("awc_0_100cm_mm").alias("awc_0_100cm_mm"))
    )


def build_drought_features(spark) -> DataFrame:
    d = spark.table(fq("silver", "drought_weekly_county"))
    order = Window.partitionBy("county_fips").orderBy("map_date")
    w4 = order.rowsBetween(-3, 0)
    w8 = order.rowsBetween(-7, 0)

    d = (
        d.withColumn("month_start", F.trunc("map_date", "month"))
        .withColumn("dsci_4wk_avg", F.when(F.count("dsci").over(w4) >= 4, F.avg("dsci").over(w4)))
        .withColumn("dsci_8wk_avg", F.when(F.count("dsci").over(w8) >= 8, F.avg("dsci").over(w8)))
        .withColumn("dsci_change_4wk", F.col("dsci") - F.lag("dsci", 4).over(order))
    )
    weather = spark.table(fq("silver", "weather_monthly_county")).select(
        "county_fips", "month_start", F.col("precip_mm").alias("precip_mm_month")
    )
    out = d.join(weather, ["county_fips", "month_start"], "left").join(
        soil_by_county(spark), "county_fips", "left"
    )
    return out.select(
        "county_fips", "state_alpha", "county_name", "map_date",
        "dsci", "pct_d1", "pct_d2",
        "dsci_4wk_avg", "dsci_8wk_avg", "dsci_change_4wk",
        "precip_mm_month", "awc_0_100cm_mm",
    )


def build_crop_features(spark) -> DataFrame:
    nass = (
        spark.table(fq("silver", "nass_crop_stats"))
        .filter(
            (F.col("statistic") == "YIELD")
            & (F.col("prodn_practice") == "ALL PRODUCTION PRACTICES")
            & (~F.col("is_combined_counties"))
            & F.col("value").isNotNull()
        )
        .select(
            "county_fips", "state_alpha", "county_name", "year", "commodity",
            F.col("short_desc").alias("yield_series"),
            F.col("value").alias("yield_value"),
            F.col("unit_desc").alias("yield_unit"),
        )
    )

    prior = Window.partitionBy("county_fips", "yield_series").orderBy("year").rowsBetween(-5, -1)
    nass = (
        nass.withColumn("n_prior", F.count("yield_value").over(prior))
        .withColumn("yield_trailing5_mean", F.when(F.col("n_prior") >= 3, F.avg("yield_value").over(prior)))
        .withColumn(
            "yield_anomaly_pct",
            (F.col("yield_value") - F.col("yield_trailing5_mean")) / F.col("yield_trailing5_mean") * 100.0,
        )
        .drop("n_prior")
    )

    drought = (
        spark.table(fq("silver", "drought_weekly_county"))
        .withColumn("year", F.year("map_date"))
        .filter(F.month("map_date").between(SEASON_START_MONTH, SEASON_END_MONTH))
        .groupBy("county_fips", "year")
        .agg(
            F.avg("dsci").alias("season_dsci_mean"),
            F.max("dsci").alias("season_dsci_max"),
            F.sum(F.when(F.col("pct_d2") >= 50, 1).otherwise(0)).cast("int").alias("season_weeks_d2_over_50"),
        )
    )

    weather = (
        spark.table(fq("silver", "weather_monthly_county"))
        .withColumn("year", F.year("month_start"))
        .filter(F.month("month_start").between(SEASON_START_MONTH, SEASON_END_MONTH))
        .groupBy("county_fips", "year")
        .agg(
            F.sum("precip_mm").alias("season_precip_mm"),
            F.avg("tmax_c").alias("season_tmax_c_mean"),
            F.count("precip_mm").cast("int").alias("season_weather_months"),
        )
    )

    out = (
        nass.join(drought, ["county_fips", "year"], "left")
        .join(weather, ["county_fips", "year"], "left")
        .join(soil_by_county(spark), "county_fips", "left")
    )
    return out.select(
        "county_fips", "state_alpha", "county_name", "year", "commodity", "yield_series",
        "yield_value", "yield_unit", "yield_trailing5_mean", "yield_anomaly_pct",
        "season_dsci_mean", "season_dsci_max", "season_weeks_d2_over_50",
        "season_precip_mm", "season_tmax_c_mean", "season_weather_months",
        "awc_0_100cm_mm",
    )


def main() -> None:
    spark = get_spark()

    weekly = build_drought_features(spark)
    run_dq(
        weekly,
        fq("gold", "county_drought_weekly_features"),
        {
            "county_fips_valid": "county_fips rlike '^[0-9]{5}$'",
            "dsci_range": "dsci between 0 and 500",
        },
    )
    write_table(weekly, "gold", "county_drought_weekly_features", "Weekly county drought features: DSCI, rolling averages, monthly precipitation and soil water capacity.")

    season = build_crop_features(spark)
    run_dq(
        season,
        fq("gold", "county_crop_season_features"),
        {
            "yield_nonnegative": "yield_value >= 0",
            "anomaly_plausible": "yield_anomaly_pct is null or yield_anomaly_pct between -100 and 500",
            "season_dsci_range": "season_dsci_mean is null or season_dsci_mean between 0 and 500",
        },
    )
    write_table(season, "gold", "county_crop_season_features", "County-year yield with trailing-mean anomaly and April-September season conditions. Intended for modeling research.")
    log.info("Gold build complete")


if __name__ == "__main__":
    main()
