FROM jupyter/pyspark-notebook:latest

USER root
RUN pip install --no-cache-dir kafka-python requests h5py pandas plotly streamlit

# Le connecteur Kafka est récupéré pendant la construction de l'image.
RUN VERSIONS=$(ls "${SPARK_HOME}/jars" | sed -n 's/^spark-core_\([0-9.]*\)-\([0-9.]*\)\.jar$/\1 \2/p') \
 && SCALA_VERSION=${VERSIONS% *} && SPARK_VERSION=${VERSIONS#* } \
 && test -n "${SCALA_VERSION}" && test -n "${SPARK_VERSION}" \
 && echo "spark.jars.packages org.apache.spark:spark-sql-kafka-0-10_${SCALA_VERSION}:${SPARK_VERSION}" >> "${SPARK_HOME}/conf/spark-defaults.conf" \
 && echo "spark.sql.session.timeZone UTC" >> "${SPARK_HOME}/conf/spark-defaults.conf"

ENV PYTHONPATH=/home/jovyan/work
USER ${NB_UID}
