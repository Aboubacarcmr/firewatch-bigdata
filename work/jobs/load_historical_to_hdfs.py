"""Copie les archives FIRMS locales dans HDFS sans les versionner dans Git."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import SparkSession


DEFAULT_LOCAL_INPUT = "/data/raw/nasa"
DEFAULT_HDFS_OUTPUT = "hdfs://namenode:9000/firewatch/raw/nasa"
DEFAULT_SPARK_MASTER = "spark://spark-master:7077"


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Copie les fichiers CSV/CSV.GZ historiques dans HDFS."
    )
    parser.add_argument("--input", default=DEFAULT_LOCAL_INPUT, help="Dossier local à copier")
    parser.add_argument(
        "--hdfs-path",
        default=DEFAULT_HDFS_OUTPUT,
        help="Dossier HDFS de destination",
    )
    parser.add_argument(
        "--master", default=DEFAULT_SPARK_MASTER, help="URL du Spark master"
    )
    return parser.parse_args()


def main() -> None:
    args = parse_arguments()
    local_input = Path(args.input).resolve()

    if not any(local_input.glob("*.csv")) and not any(local_input.glob("*.csv.gz")):
        raise FileNotFoundError(
            f"Aucune archive trouvée dans {local_input}. "
            "Télécharger d'abord les fichiers NASA avec init.sh."
        )

    spark = (
        SparkSession.builder.appName("firewatch-load-historical-to-hdfs")
        .master(args.master)
        .getOrCreate()
    )

    try:
        # Le format texte conserve les lignes du CSV. Les fichiers sont alors disponibles
        # dans HDFS et peuvent être relus par le job batch avec le lecteur CSV de Spark.
        # Seuls les CSV sont pris : pas les .zip ni les téléchargements incomplets (.part).
        source_uri = local_input.as_uri() + "/*{.csv,.csv.gz}"
        raw_lines = spark.read.text(source_uri)

        if raw_lines.rdd.isEmpty():
            raise RuntimeError("Les fichiers locaux sont vides.")

        line_count = raw_lines.count()
        print(f"{line_count} lignes vont être copiées dans {args.hdfs_path}")
        raw_lines.write.mode("overwrite").text(args.hdfs_path)
        print("Chargement HDFS terminé.")
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Erreur de chargement HDFS : {error}", file=sys.stderr)
        raise
