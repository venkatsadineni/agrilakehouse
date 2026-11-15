"""Build silver tables: typed, deduplicated and standardized (county_fips) entity tables.

Data quality rules run BEFORE each table is written, so a failing rule stops the pipeline without
overwriting the previous good silver table. Results are logged to governance.dq_results.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import STATE_FIPS, fq, get_spark, log, run_dq


def write_table(df: DataFrame, schema: str, name: str, comment: str) -> None:
    target = fq(schema, name)
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target))
    get_spark().sql(f"COMMENT ON TABLE {target} IS '{comment}'")
    log.info("Wrote %s", target)


def latest_by(df: DataFrame, keys: list[str], order_col: str = "_ingested_at") -> DataFrame:
    """Keep the most recently ingested row per key."""
    keys = [k for k in keys if k in df.columns]
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


# ----------------------------------------------------------------------------------------
# NASS
# ----------------------------------------------------------------------------------------
def build_nass(spark) -> DataFrame:
    raw = spark.table(fq("bronze", "raw_nass")).filter(F.col("agg_level_desc") == "COUNTY")
    df = (
        raw.withColumn("state_fips", F.lpad(F.col("state_fips_code"), 2, "0"))
        .withColumn("county_code_p", F.lpad(F.col("county_code"), 3, "0"))
        .withColumn("county_fips", F.concat(F.col("state_fips"), F.col("county_code_p")))
        .withColumn("value_clean", F.trim(F.regexp_replace(F.col("Value"), ",", "")))
        .withColumn("is_suppressed", F.col("value_clean").rlike(r"^\(.*\)$"))
        .withColumn("value_num", F.expr("try_cast(value_clean as double)"))
        .withColumn("year_int", F.expr("try_cast(year as int)"))
    )
    df = latest_by(
        df,
        [
            "county_fips", "year", "short_desc", "class_desc", "prodn_practice_desc",
            "domain_desc", "reference_period_desc", "freq_desc",
        ],
    )
    return df.select(
        "county_fips",
        "state_alpha",
        "county_name",
        F.col("year_int").alias("year"),
        F.col("commodity_desc").alias("commodity"),
        F.col("statisticcat_desc").alias("statistic"),
        "short_desc",
        "class_desc",
        F.col("prodn_practice_desc").alias("prodn_practice"),
        "unit_desc",
        F.col("value_num").alias("value"),
        "is_suppressed",
        (F.col("county_code_p") == "998").alias("is_combined_counties"),
        "_ingested_at",
    )


# ----------------------------------------------------------------------------------------
# Drought
# ----------------------------------------------------------------------------------------
def build_drought(spark) -> DataFrame:
    raw = spark.table(fq("bronze", "raw_drought"))
    iso = F.expr("try_cast(substring(MapDate, 1, 10) as date)")
    compact = F.expr("try_cast(concat(substring(MapDate,1,4),'-',substring(MapDate,5,2),'-',substring(MapDate,7,2)) as date)")
    cols = {c: F.expr(f"try_cast(`{c}` as double)") for c in ["None", "D0", "D1", "D2", "D3", "D4"]}
    df = raw.select(
        F.lpad(F.col("FIPS"), 5, "0").alias("county_fips"),
        F.col("State").alias("state_alpha"),
        F.col("County").alias("county_name"),
        F.coalesce(iso, compact).alias("map_date"),
        *[cols[c].alias(f"pct_{c.lower()}") for c in ["None", "D0", "D1", "D2", "D3", "D4"]],
        "_ingested_at",
    )
    df = latest_by(df, ["county_fips", "map_date"])
    return df.withColumn(
        "dsci", F.col("pct_d0") + F.col("pct_d1") + F.col("pct_d2") + F.col("pct_d3") + F.col("pct_d4")
    )


# ----------------------------------------------------------------------------------------
# Weather (NOAA GSOM)
# ----------------------------------------------------------------------------------------
def build_weather(spark) -> DataFrame:
    raw = spark.table(fq("bronze", "raw_noaa"))
    df = raw.select(
        F.lpad(F.col("county_fips"), 5, "0").alias("county_fips"),
        F.expr("try_cast(substring(`date`, 1, 10) as date)").alias("month_start"),
        F.col("datatype"),
        F.col("station"),
        F.expr("try_cast(`value` as double)").alias("val"),
        "_ingested_at",
    )
    df = latest_by(df, ["county_fips", "month_start", "datatype", "station"])
    return df.groupBy("county_fips", "month_start").agg(
        F.avg(F.when(F.col("datatype") == "PRCP", F.col("val"))).alias("precip_mm"),
        F.avg(F.when(F.col("datatype") == "TMAX", F.col("val"))).alias("tmax_c"),
        F.avg(F.when(F.col("datatype") == "TMIN", F.col("val"))).alias("tmin_c"),
        F.countDistinct(F.when(F.col("datatype") == "PRCP", F.col("station"))).cast("int").alias("n_stations"),
    )


# ----------------------------------------------------------------------------------------
# Soil (SSURGO)
# ----------------------------------------------------------------------------------------
def build_soil(spark) -> DataFrame:
    raw = spark.table(fq("bronze", "raw_ssurgo"))
    df = raw.select(
        "areasymbol",
        "mukey",
        F.expr("try_cast(muacres as double)").alias("acres"),
        F.expr("try_cast(aws0100wta as double)").alias("aws_cm"),
        F.col("hydgrpdcd").alias("hydgrp"),
        "_ingested_at",
    )
    df = latest_by(df, ["mukey"])

    agg = df.groupBy("areasymbol").agg(
        F.sum("acres").alias("mapped_acres"),
        (
            F.sum(F.when(F.col("aws_cm").isNotNull(), F.col("aws_cm") * F.col("acres")))
            / F.sum(F.when(F.col("aws_cm").isNotNull(), F.col("acres")))
            * F.lit(10.0)  # cm -> mm
        ).alias("awc_0_100cm_mm"),
    )

    hyd = df.filter(F.col("hydgrp").isNotNull()).groupBy("areasymbol", "hydgrp").agg(F.sum("acres").alias("a"))
    w = Window.partitionBy("areasymbol").orderBy(F.col("a").desc())
    hyd = (
        hyd.withColumn("rn", F.row_number().over(w))
        .filter("rn = 1")
        .select("areasymbol", F.col("hydgrp").alias("dominant_hydgrp"))
    )

    sf = get_spark().createDataFrame(list(STATE_FIPS.items()), "state_alpha string, state_fips string")
    out = agg.join(hyd, "areasymbol", "left")
    out = (
        out.withColumn("state_alpha", F.substring("areasymbol", 1, 2))
        .join(sf, "state_alpha", "left")
        .withColumn(
            "county_fips",
            F.when(
                F.col("areasymbol").rlike(r"^[A-Z]{2}[0-9]{3}$"),
                F.concat(F.col("state_fips"), F.substring("areasymbol", 3, 3)),
            ),
        )
    )
    return out.select("areasymbol", "county_fips", "awc_0_100cm_mm", "dominant_hydgrp", "mapped_acres")


# ----------------------------------------------------------------------------------------
def main() -> None:
    spark = get_spark()

    nass = build_nass(spark)
    run_dq(
        nass,
        fq("silver", "nass_crop_stats"),
        {
            "county_fips_valid": "county_fips rlike '^[0-9]{5}$'",
            "year_in_range": "year between 1900 and 2100",
            "value_nonnegative": "value is null or value >= 0",
            "unit_present": "unit_desc is not null",
        },
    )
    write_table(nass, "silver", "nass_crop_stats", "NASS county crop statistics, typed and deduplicated. Suppressed values are flagged and null.")

    drought = build_drought(spark)
    run_dq(
        drought,
        fq("silver", "drought_weekly_county"),
        {
            "county_fips_valid": "county_fips rlike '^[0-9]{5}$'",
            "map_date_present": "map_date is not null",
            "pct_d0_range": "pct_d0 between 0 and 100",
            "pct_d4_range": "pct_d4 between 0 and 100",
        },
    )
    # Sanity check on the cumulative assumption. Logged but does not stop the run.
    run_dq(
        drought,
        fq("silver", "drought_weekly_county"),
        {
            "cumulative_monotonic": (
                "pct_d0 >= pct_d1 - 0.01 and pct_d1 >= pct_d2 - 0.01 and "
                "pct_d2 >= pct_d3 - 0.01 and pct_d3 >= pct_d4 - 0.01"
            )
        },
        fail_hard=False,
    )
    write_table(drought, "silver", "drought_weekly_county", "US Drought Monitor weekly county percent area by category (cumulative) with DSCI.")

    weather = build_weather(spark)
    run_dq(
        weather,
        fq("silver", "weather_monthly_county"),
        {
            "county_fips_valid": "county_fips rlike '^[0-9]{5}$'",
            "month_present": "month_start is not null",
            "precip_nonnegative": "precip_mm is null or precip_mm >= 0",
            "tmax_plausible": "tmax_c is null or tmax_c between -60 and 60",
        },
    )
    write_table(weather, "silver", "weather_monthly_county", "NOAA GSOM monthly precipitation and temperature, averaged across stations per county.")

    soil = build_soil(spark)
    run_dq(
        soil,
        fq("silver", "soil_county"),
        {
            "county_fips_valid": "county_fips rlike '^[0-9]{5}$'",
            "awc_plausible": "awc_0_100cm_mm is null or awc_0_100cm_mm between 0 and 1500",
        },
        max_fail_rate=0.10,  # some survey areas are not counties (parks, special areas)
    )
    write_table(soil, "silver", "soil_county", "NRCS SSURGO acre-weighted soil attributes by survey area (approximately county).")


if __name__ == "__main__":
    main()
