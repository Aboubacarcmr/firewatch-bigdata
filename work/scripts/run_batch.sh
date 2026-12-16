#!/bin/sh
set -eu

SPARK_MASTER_URL=${SPARK_MASTER_URL:-spark://spark-master:7077}
INPUT_PATH=${INPUT_PATH:-hdfs://namenode:9000/firewatch/raw/nasa}
OUTPUT_PATH=${OUTPUT_PATH:-hdfs://namenode:9000/firewatch/processed/batch}

spark-submit \
  --master "$SPARK_MASTER_URL" \
  /home/jovyan/work/jobs/batch_fire_history.py \
  --input "$INPUT_PATH" \
  --output "$OUTPUT_PATH" \
  --master "$SPARK_MASTER_URL"
