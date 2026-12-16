"""Streaming FireWatch : topic Kafka « fire-events » -> Parquet dans HDFS.

Deux résultats sont écrits dans /firewatch/processed/stream/ :
  events/     événements valides et sans doublon (carte, FRP, confiance) ;
  agg_10min/  nombre de détections et FRP moyenne par fenêtre de 10 minutes.

Lancement dans le conteneur pyspark-notebook :
  spark-submit --master spark://spark-master:7077 work/jobs/stream_fire_events.py
"""

import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("source", StringType()),
    StructField("satellite", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("acq_date", StringType()),
    StructField("acq_time", StringType()),
    StructField("brightness", DoubleType()),
    StructField("confidence", StringType()),
    StructField("frp", DoubleType()),
    StructField("ingestion_ts", StringType()),
])

# FIRMS publie avec plusieurs heures de retard et le producteur relit la journée
# entière : on garde donc 2 jours d'état pour reconnaître les doublons.
WATERMARK = "2 days"
WINDOW = "10 minutes"


def parse_args():
    parser = argparse.ArgumentParser(description="Traite le flux fire-events")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    parser.add_argument("--topic", default="fire-events")
    parser.add_argument("--output", default="hdfs://namenode:9000/firewatch/processed/stream")
    parser.add_argument("--checkpoint", default="file:///home/jovyan/work/checkpoints/stream")
    parser.add_argument("--trigger", default="30 seconds", help="durée d'un micro-batch")
    parser.add_argument("--once", action="store_true",
                        help="traite ce qui est déjà dans Kafka puis s'arrête")
    return parser.parse_args()


def read_kafka(spark, bootstrap, topic):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 50000)
        .load()
    )


def clean_events(raw):
    """JSON Kafka -> événements valides, datés et sans doublon."""
    events = (
        raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"))
        .select("event.*")
        # Heure du passage du satellite, en UTC.
        .withColumn("event_time",
                    F.to_timestamp(F.concat_ws(" ", "acq_date", "acq_time"), "yyyy-MM-dd HHmm"))
    )
    # Un JSON illisible donne des champs null : il est écarté par ces conditions.
    valid = events.where(
        F.col("event_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("latitude").between(-90, 90)
        & F.col("longitude").between(-180, 180)
        & (F.col("frp") >= 0)
    )
    return valid.withWatermark("event_time", WATERMARK).dropDuplicates(["event_id", "event_time"])


def aggregate(events):
    return (
        events.groupBy(F.window("event_time", WINDOW))
        .agg(F.count("*").alias("detections"), F.avg("frp").alias("frp_mean"))
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "detections",
            F.round("frp_mean", 2).alias("frp_mean"),
        )
    )


def write_aggregates(path):
    """Écrit les fenêtres modifiées par chaque micro-batch dans son propre dossier.

    Une fenêtre peut être mise à jour plusieurs fois : la ligne qui a le plus grand
    updated_at est la bonne. Si Spark rejoue un batch, son dossier est remplacé.
    """
    def write(batch, batch_id):
        (
            batch.withColumn("updated_at", F.current_timestamp())
            .coalesce(1)
            .write.mode("overwrite")
            .parquet(f"{path}/batch_id={batch_id}")
        )
    return write


def main():
    args = parse_args()
    spark = (
        SparkSession.builder.appName("firewatch-streaming")
        .config("spark.sql.session.timeZone", "UTC")
        # Petit volume : 4 partitions suffisent au lieu des 200 par défaut.
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    events = clean_events(read_kafka(spark, args.bootstrap, args.topic))
    trigger = {"availableNow": True} if args.once else {"processingTime": args.trigger}

    events_query = (
        events.writeStream.queryName("events")
        .format("parquet")
        .outputMode("append")
        .partitionBy("acq_date")
        .option("path", f"{args.output}/events")
        .option("checkpointLocation", f"{args.checkpoint}/events")
        .trigger(**trigger)
        .start()
    )
    aggregates_query = (
        aggregate(events).writeStream.queryName("agg_10min")
        .outputMode("update")
        .foreachBatch(write_aggregates(f"{args.output}/agg_10min"))
        .option("checkpointLocation", f"{args.checkpoint}/agg_10min")
        .trigger(**trigger)
        .start()
    )

    if args.once:
        events_query.awaitTermination()
        aggregates_query.awaitTermination()
    else:
        # S'arrête dès qu'une des deux requêtes échoue, pour que l'erreur soit visible.
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
