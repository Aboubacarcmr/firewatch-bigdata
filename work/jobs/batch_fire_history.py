"""Nettoie les archives NASA FIRMS présentes dans HDFS et produit des agrégations."""

from __future__ import annotations

import argparse
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession, functions as F


DEFAULT_HDFS_INPUT = "hdfs://namenode:9000/firewatch/raw/nasa"
DEFAULT_HDFS_OUTPUT = "hdfs://namenode:9000/firewatch/processed/batch"
DEFAULT_SPARK_MASTER = "spark://spark-master:7077"

# Mêmes noms de satellites que dans work/scripts/firms_producer.py.
SATELLITE_NAMES = {
    "N": "Suomi-NPP",
    "N20": "NOAA-20",
    "1": "NOAA-20",
    "N21": "NOAA-21",
    "2": "NOAA-21",
    "A": "Aqua",
    "T": "Terra",
}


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


def read_archives(spark: SparkSession, path: str) -> DataFrame:
    """Lit les CSV sans perdre de ligne, même quand un gros fichier est découpé.

    Dans HDFS, seul le premier morceau d'un fichier contient l'en-tête. Avec l'option
    header=True, Spark supprimerait la première ligne de chaque morceau : on cherche
    donc l'en-tête nous-mêmes, puis on retire les lignes d'en-tête.
    """

    lines = spark.read.text(path)
    headers = [
        row["value"].strip().lower()
        for row in lines.filter(F.lower("value").startswith("latitude,")).distinct().collect()
    ]
    if not headers:
        raise RuntimeError("Aucun en-tête CSV FIRMS trouvé dans les fichiers.")

    # Les fichiers récents n'ont pas la dernière colonne « type » : on garde l'en-tête
    # le plus long, et les autres doivent avoir les mêmes colonnes dans le même ordre.
    def comparable(header: str) -> str:
        return header.replace("bright_ti4", "brightness").replace("bright_ti5", "bright_t31")

    header = max(headers, key=lambda value: value.count(","))
    if any(not comparable(header).startswith(comparable(other)) for other in headers):
        raise RuntimeError("Les fichiers n'ont pas tous les mêmes colonnes.")

    schema = ", ".join(f"`{column.strip()}` string" for column in header.split(","))
    raw = spark.read.schema(schema).option("mode", "PERMISSIVE").csv(path)
    return raw.filter(F.lower("latitude") != "latitude")


def first_existing_column(frame: DataFrame, candidates: Iterable[str]):
    """Renvoie la première colonne disponible, sans dépendre de la casse du CSV."""

    columns = {column.lower(): column for column in frame.columns}
    for candidate in candidates:
        if candidate.lower() in columns:
            return F.col(columns[candidate.lower()])
    return F.lit(None)


def normalise_events(raw: DataFrame) -> DataFrame:
    """Transforme les colonnes FIRMS en un schéma commun au projet."""

    satellite_map = F.create_map(*[F.lit(text) for pair in SATELLITE_NAMES.items() for text in pair])
    latitude = first_existing_column(raw, ["latitude"]).cast("double")
    longitude = first_existing_column(raw, ["longitude"]).cast("double")
    date_value = F.to_date(first_existing_column(raw, ["acq_date", "date"]))
    time_digits = F.regexp_replace(
        first_existing_column(raw, ["acq_time", "time"]).cast("string"), r"\.0$", ""
    )
    time_value = F.lpad(time_digits, 4, "0")
    satellite_code = first_existing_column(raw, ["satellite", "platform"]).cast("string")
    satellite = F.coalesce(
        satellite_map[F.trim(satellite_code)], satellite_code, F.lit("non_renseigne")
    )
    brightness = F.coalesce(
        first_existing_column(raw, ["bright_ti4", "brightness", "bright_ti5"]).cast(
            "double"
        ),
        F.lit(None).cast("double"),
    )
    # VIIRS donne l/n/h, MODIS un pourcentage : on garde trois niveaux.
    confidence_value = F.lower(
        F.trim(first_existing_column(raw, ["confidence"]).cast("string"))
    )
    confidence_percent = confidence_value.cast("int")
    confidence = (
        F.when(confidence_percent < 30, "low")
        .when(confidence_percent < 80, "nominal")
        .when(confidence_percent >= 80, "high")
        .when(confidence_value == "l", "low")
        .when(confidence_value == "n", "nominal")
        .when(confidence_value == "h", "high")
        .otherwise(confidence_value)
    )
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
            # Même règle que le producteur Kafka : voir docs/realtime.md.
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("satellite"),
                    F.format_string("%.5f", F.col("latitude")),
                    F.format_string("%.5f", F.col("longitude")),
                    F.date_format(F.col("acq_date"), "yyyy-MM-dd"),
                    F.col("acq_time"),
                ),
                256,
            ),
        )
        .dropDuplicates(["event_id"])
        .withColumn("event_ts", F.to_timestamp(F.concat_ws(" ", "acq_date", "acq_time"), "yyyy-MM-dd HHmm"))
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
        events = normalise_events(read_archives(spark, args.input)).cache()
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
