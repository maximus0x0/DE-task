"""
PySpark script to process NYC TLC Yellow Taxi historical data (2009-2023).

Reads raw parquet files, applies staging-layer cleaning (matching dbt logic),
computes daily revenue aggregation, and writes partitioned parquet output.

Usage:
    # Local (standalone mode)
    spark-submit process_historical.py \
        --input "data/yellow_tripdata_*.parquet" \
        --zones "data/taxi_zone_lookup.csv" \
        --output "output/agg_daily_revenue"

    # S3 (EMR / Glue)
    spark-submit process_historical.py \
        --input "s3://nyc-tlc/trip data/yellow_tripdata_*.parquet" \
        --zones "s3://my-bucket/reference/taxi_zone_lookup.csv" \
        --output "s3://my-bucket/output/agg_daily_revenue"
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    TimestampType,
)


def create_spark_session(app_name: str = "nyc_taxi_historical") -> SparkSession:
    """Create a SparkSession with tuned configuration for large-scale parquet processing."""
    return (
        SparkSession.builder.appName(app_name)
        # Adaptive Query Execution — lets Spark auto-tune shuffle partitions,
        # coalesce small partitions, and optimise skewed joins at runtime.
        # Critical for 1.5B rows where partition sizes vary wildly by year/month.
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        # Parquet optimisations
        .config("spark.sql.parquet.mergeSchema", "false")  # all files share schema
        .config("spark.sql.parquet.filterPushdown", "true")
        # Shuffle partitions — 200 is the default; for 1.5B rows across ~180 months,
        # 200 is reasonable. AQE will coalesce if too many are empty.
        .config("spark.sql.shuffle.partitions", "200")
        .getOrCreate()
    )


def read_raw_trips(spark: SparkSession, input_path: str):
    """
    Read raw yellow taxi parquet files.

    Uses mergeSchema=false because all TLC parquet files share the same schema.
    Spark will read all matching files in parallel across executors.
    """
    return spark.read.parquet(input_path)


def read_zone_lookup(spark: SparkSession, zones_path: str):
    """
    Read the taxi zone lookup CSV.

    This is a small reference table (265 rows). We broadcast it during joins
    to avoid shuffling the large trips DataFrame.
    """
    return (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(zones_path)
        .select(
            F.col("LocationID").cast(IntegerType()).alias("location_id"),
            F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone_name"),
            F.col("service_zone"),
        )
    )


def apply_staging_logic(df):
    """
    Apply the same cleaning logic as dbt stg_yellow_trips + int_trips_enriched.

    Mirrors:
    - stg_yellow_trips.sql: rename to snake_case, cast types, compute trip_duration_minutes
    - int_trips_enriched.sql: filter invalid records

    Deduplication: dropDuplicates() matches SELECT DISTINCT in the dbt staging model.
    """
    staged = (
        df.dropDuplicates()
        .select(
            # Identifiers
            F.col("VendorID").cast(IntegerType()).alias("vendor_id"),
            F.col("PULocationID").cast(IntegerType()).alias("pickup_location_id"),
            F.col("DOLocationID").cast(IntegerType()).alias("dropoff_location_id"),
            # Timestamps
            F.col("tpep_pickup_datetime").cast(TimestampType()).alias("pickup_datetime"),
            F.col("tpep_dropoff_datetime").cast(TimestampType()).alias("dropoff_datetime"),
            # Trip info
            F.col("passenger_count").cast(IntegerType()).alias("passenger_count"),
            F.col("trip_distance").cast(DoubleType()).alias("trip_distance"),
            F.col("RatecodeID").cast(IntegerType()).alias("rate_code_id"),
            F.col("store_and_fwd_flag").cast("string").alias("store_and_fwd_flag"),
            # Payment
            F.col("payment_type").cast(IntegerType()).alias("payment_type"),
            F.col("fare_amount").cast(DoubleType()).alias("fare_amount"),
            F.col("extra").cast(DoubleType()).alias("extra"),
            F.col("mta_tax").cast(DoubleType()).alias("mta_tax"),
            F.col("tip_amount").cast(DoubleType()).alias("tip_amount"),
            F.col("tolls_amount").cast(DoubleType()).alias("tolls_amount"),
            F.col("improvement_surcharge").cast(DoubleType()).alias("improvement_surcharge"),
            F.col("total_amount").cast(DoubleType()).alias("total_amount"),
            F.col("congestion_surcharge").cast(DoubleType()).alias("congestion_surcharge"),
            F.col("airport_fee").cast(DoubleType()).alias("airport_fee"),
            # Computed: trip duration in minutes
            (
                (
                    F.col("tpep_dropoff_datetime").cast("long")
                    - F.col("tpep_pickup_datetime").cast("long")
                )
                / 60
            ).alias("trip_duration_minutes"),
        )
    )

    # Filter invalid records — same rules as int_trips_enriched.sql
    cleaned = staged.filter(
        (F.col("trip_distance") > 0)
        & (F.col("fare_amount") > 0)
        & (F.col("passenger_count") > 0)
        & (F.col("trip_duration_minutes") >= 1)
        & (F.col("trip_duration_minutes") <= 180)
    )

    return cleaned


def compute_daily_revenue(df):
    """
    Compute daily revenue aggregation — equivalent to dbt agg_daily_revenue.sql.

    Groups by trip_date and computes: total_trips, total_fare, avg_fare,
    total_tips, tip_rate_pct.

    Adds year and month columns for partitioned output.
    """
    daily = (
        df.withColumn("trip_date", F.to_date("pickup_datetime"))
        .groupBy("trip_date")
        .agg(
            F.count("*").alias("total_trips"),
            F.sum("fare_amount").alias("total_fare"),
            F.avg("fare_amount").alias("avg_fare"),
            F.sum("tip_amount").alias("total_tips"),
        )
        .withColumn(
            "tip_rate_pct",
            F.when(F.col("total_fare") > 0, F.round(F.col("total_tips") / F.col("total_fare") * 100, 2)).otherwise(0),
        )
        # Partition columns derived from trip_date
        .withColumn("year", F.year("trip_date"))
        .withColumn("month", F.month("trip_date"))
        .orderBy("trip_date")
    )

    return daily


def enrich_with_zones(trips_df, zones_df):
    """
    Join trips with zone lookup for pickup and dropoff locations.

    Uses broadcast join because zones_df is tiny (265 rows, ~10 KB).
    Broadcasting avoids shuffling the 1.5B-row trips DataFrame across the cluster.
    Without broadcast, Spark would hash-partition both DataFrames on the join key,
    moving terabytes of trip data across the network for a join with a 10 KB table.
    """
    enriched = (
        trips_df.join(
            F.broadcast(zones_df.alias("pz")),
            trips_df.pickup_location_id == F.col("pz.location_id"),
            "left",
        )
        .withColumnRenamed("borough", "pickup_borough")
        .withColumnRenamed("zone_name", "pickup_zone")
        .withColumnRenamed("service_zone", "pickup_service_zone")
        .drop("location_id")
        .join(
            F.broadcast(zones_df.alias("dz")),
            trips_df.dropoff_location_id == F.col("dz.location_id"),
            "left",
        )
        .withColumnRenamed("borough", "dropoff_borough")
        .withColumnRenamed("zone_name", "dropoff_zone")
        .withColumnRenamed("service_zone", "dropoff_service_zone")
        .drop("location_id")
    )
    return enriched


def write_partitioned_output(df, output_path: str) -> None:
    """
    Write output as partitioned Parquet files: partitioned by year, month.

    repartition("year", "month") ensures each output partition file corresponds
    to exactly one year-month combination. Without this, Spark would write
    200 files (one per shuffle partition) with mixed months — downstream readers
    would need to scan all files even for a single month's query.

    With repartition, a query for "2023-06" only reads files in year=2023/month=6/.
    This is the standard partitioning strategy for time-series data in data lakes.

    coalesce(1) within each partition writes a single file per year-month.
    For 1.5B rows across ~180 months, each file is ~50-100 MB — well within
    the optimal Parquet file size range (128 MB target).
    """
    (
        df.repartition("year", "month")
        .write.mode("overwrite")
        .partitionBy("year", "month")
        .parquet(output_path)
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Process NYC TLC Yellow Taxi historical data (2009-2023)"
    )
    parser.add_argument(
        "--input",
        required=True,
        help="Path or glob to raw parquet files (local or s3://)",
    )
    parser.add_argument(
        "--zones",
        required=True,
        help="Path to taxi_zone_lookup.csv (local or s3://)",
    )
    parser.add_argument(
        "--output",
        required=True,
        help="Output path for partitioned parquet (local or s3://)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)

    spark = create_spark_session()

    print(f"Reading raw trips from: {args.input}")
    raw_trips = read_raw_trips(spark, args.input)
    raw_count = raw_trips.count()
    print(f"Raw trip count: {raw_count:,}")

    print(f"Reading zone lookup from: {args.zones}")
    zones = read_zone_lookup(spark, args.zones)
    print(f"Zone count: {zones.count()}")

    print("Applying staging + cleaning logic...")
    cleaned_trips = apply_staging_logic(raw_trips)

    # Cache the cleaned DataFrame because it's used for both:
    # 1. Zone enrichment (full enriched dataset for potential further use)
    # 2. Daily revenue aggregation
    # Without caching, Spark would re-read and re-clean the parquet files
    # for each downstream action, doubling I/O on 1.5B rows.
    cleaned_trips.cache()
    clean_count = cleaned_trips.count()  # materialise cache
    print(f"Clean trip count: {clean_count:,} ({raw_count - clean_count:,} records filtered)")

    print("Enriching with zone names (broadcast join)...")
    enriched_trips = enrich_with_zones(cleaned_trips, zones)

    print("Computing daily revenue aggregation...")
    daily_revenue = compute_daily_revenue(enriched_trips)

    print(f"Writing partitioned output to: {args.output}")
    write_partitioned_output(daily_revenue, args.output)

    # Show sample output
    print("\nSample output (first 10 rows):")
    daily_revenue.show(10, truncate=False)

    total_days = daily_revenue.count()
    print(f"\nDone. Wrote {total_days:,} daily records partitioned by year/month.")

    # Unpersist cached data
    cleaned_trips.unpersist()

    spark.stop()


if __name__ == "__main__":
    main()
