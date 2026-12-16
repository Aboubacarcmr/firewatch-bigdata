"""Nettoie les archives NASA FIRMS présentes dans HDFS et produit des agrégations."""

from __future__ import annotations

import argparse
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession, functions as F


DEFAULT_HDFS_INPUT = "hdfs://namenode:9000/firewatch/raw/nasa"
DEFAULT_HDFS_OUTPUT = "hdfs://namenode:9000/firewatch/processed/batch"
DEFAULT_SPARK_MASTER = "spark://spark-master:7077"


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Nettoie et agrège les archives historiques NASA FIRMS."
    )
    parser.add_argument("--input", default=DEFAULT_HDFS_INPUT, help="Dossier HDFS source")
    parser.add_argument(
        "--output", default=DEFAULT_HDFS_OUTPUT, help="Dossier HDFS de sortie"
    )
    parser.add_argument(
        "--master", default=DEFAULT_SPARK_MASTER, help="URL du Spark master"
    )
    return parser.parse_args()


def first_existing_column(frame: DataFrame, candidates: Iterable[str]):
    """Renvoie la première colonne disponible, sans dépendre de la casse du CSV."""

    columns = {column.lower(): column for column in frame.columns}
    for candidate in candidates:
        if candidate.lower() in columns:
            return F.col(columns[candidate.lower()])
    return F.lit(None)


def normalise_events(raw: DataFrame) -> DataFrame:
    """Transforme les colonnes FIRMS en un schéma commun au projet."""

    latitude = first_existing_column(raw, ["latitude"]).cast("double")
    longitude = first_existing_column(raw, ["longitude"]).cast("double")
    date_value = F.to_date(first_existing_column(raw, ["acq_date", "date"]))
    time_digits = F.regexp_replace(
        first_existing_column(raw, ["acq_time", "time"]).cast("string"), r"\.0$", ""
    )
    time_value = F.concat(
        F.substring(F.lpad(time_digits, 4, "0"), 1, 2),
        F.lit(":"),
        F.substring(F.lpad(time_digits, 4, "0"), 3, 2),
    )
    satellite = F.coalesce(
        first_existing_column(raw, ["satellite", "platform"]).cast("string"),
        F.lit("non_renseigne"),
    )
    brightness = F.coalesce(
        first_existing_column(raw, ["bright_ti4", "brightness", "bright_ti5"]).cast(
            "double"
        ),
        F.lit(None).cast("double"),
    )
    confidence = first_existing_column(raw, ["confidence"]).cast("string")
    frp = first_existing_column(raw, ["frp", "fire_radiative_power"]).cast("double")

    standardised = raw.select(
        F.lit("NASA_FIRMS_VIIRS").alias("source"),
        satellite.alias("satellite"),
        latitude.alias("latitude"),
        longitude.alias("longitude"),
        date_value.alias("acq_date"),
        time_value.alias("acq_time"),
        brightness.alias("brightness"),
        confidence.alias("confidence"),
        frp.alias("frp"),
    )

    valid_events = standardised.filter(
        F.col("latitude").between(-90, 90)
        & F.col("longitude").between(-180, 180)
        & F.col("acq_date").isNotNull()
        & F.col("frp").isNotNull()
    )

    return (
        valid_events.withColumn(
            "event_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("source"),
                    F.col("satellite"),
                    F.round(F.col("latitude"), 6).cast("string"),
                    F.round(F.col("longitude"), 6).cast("string"),
                    F.date_format(F.col("acq_date"), "yyyy-MM-dd"),
                    F.col("acq_time"),
                    F.round(F.col("frp"), 3).cast("string"),
                ),
                256,
            ),
        )
        .dropDuplicates(["event_id"])
        .withColumn("event_ts", F.to_timestamp(F.concat_ws(" ", "acq_date", "acq_time")))
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("year", F.year("acq_date"))
        .withColumn("month", F.date_format("acq_date", "yyyy-MM"))
        .withColumn("lat_cell", F.floor("latitude").cast("integer"))
        .withColumn("lon_cell", F.floor("longitude").cast("integer"))
        .withColumn(
            "geo_cell", F.concat_ws("_", F.col("lat_cell"), F.col("lon_cell"))
        )
        .select(
            "event_id",
            "source",
            "satellite",
            "latitude",
            "longitude",
            F.date_format("acq_date", "yyyy-MM-dd").alias("acq_date"),
            "acq_time",
            "event_ts",
            "brightness",
            "confidence",
            "frp",
            "ingestion_ts",
            "year",
            "month",
            "lat_cell",
            "lon_cell",
            "geo_cell",
        )
    )


def write_aggregations(events: DataFrame, output_path: str) -> None:
    """Écrit les tables Parquet nécessaires au futur dashboard."""

    events.write.mode("overwrite").partitionBy("year", "month").parquet(
        f"{output_path}/events"
    )

    daily = events.groupBy("acq_date").agg(
        F.count("event_id").alias("fire_count"),
        F.round(F.avg("frp"), 2).alias("avg_frp"),
        F.round(F.sum("frp"), 2).alias("total_frp"),
    )
    daily.write.mode("overwrite").parquet(f"{output_path}/daily")

    monthly = events.groupBy("year", "month").agg(
        F.count("event_id").alias("fire_count"),
        F.round(F.avg("frp"), 2).alias("avg_frp"),
        F.round(F.sum("frp"), 2).alias("total_frp"),
    )
    monthly.write.mode("overwrite").parquet(f"{output_path}/monthly")

    geographic_cells = events.groupBy("lat_cell", "lon_cell", "geo_cell").agg(
        F.count("event_id").alias("fire_count"),
        F.round(F.avg("frp"), 2).alias("avg_frp"),
        F.round(F.sum("frp"), 2).alias("total_frp"),
    )
    geographic_cells.write.mode("overwrite").parquet(
        f"{output_path}/geographic_cells"
    )


def main() -> None:
    args = parse_arguments()
    spark = (
        SparkSession.builder.appName("firewatch-historical-batch")
        .master(args.master)
        .getOrCreate()
    )

    try:
        raw = spark.read.option("header", True).option("mode", "PERMISSIVE").csv(args.input)
        # Chaque fichier source possède son propre en-tête. Les en-têtes intermédiaires
        # sont donc retirés avant la normalisation.
        raw = raw.filter(F.lower(F.col("latitude")) != "latitude")

        events = normalise_events(raw).cache()
        event_count = events.count()
        if event_count == 0:
            raise RuntimeError("Aucun événement valide après le nettoyage des données.")

        print(f"{event_count} événements valides et uniques seront écrits dans HDFS.")
        write_aggregations(events, args.output.rstrip("/"))
        print("Traitement batch terminé.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
