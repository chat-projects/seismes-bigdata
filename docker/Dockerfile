# Image unique pour tous les services Python : Spark (master, worker, jobs), producteur Kafka,
# chargement HDFS et tableau de bord. Une seule image = mêmes versions de Spark et de Python partout.
FROM jupyter/pyspark-notebook:latest

# numpy et pandas sont épinglés à leur version d'origine : sans cela, pip met numpy à jour pour
# Streamlit et le pandas de l'image (compilé pour l'ancien numpy) ne se charge plus.
RUN NUMPY=$(python -c "import numpy; print(numpy.__version__)") \
 && PANDAS=$(python -c "import pandas; print(pandas.__version__)") \
 && pip install --no-cache-dir kafka-python==2.3.3 requests hdfs==2.7.3 "streamlit>=1.37,<2" "plotly>=5.20,<6" \
        "numpy==${NUMPY}" "pandas==${PANDAS}" \
 && python -c "import pandas, streamlit, plotly; print('pandas', pandas.__version__, 'streamlit', streamlit.__version__)"

# Connecteur Kafka à la version exacte de Spark et de Scala de l'image
USER root
RUN VERSIONS=$(ls "${SPARK_HOME}/jars" | sed -n 's/^spark-core_\([0-9.]*\)-\([0-9.]*\)\.jar$/\1 \2/p') \
 && SCALA_VERSION=${VERSIONS% *} && SPARK_VERSION=${VERSIONS#* } \
 && test -n "${SCALA_VERSION}" && test -n "${SPARK_VERSION}" \
 && echo "spark.jars.packages org.apache.spark:spark-sql-kafka-0-10_${SCALA_VERSION}:${SPARK_VERSION}" >> "${SPARK_HOME}/conf/spark-defaults.conf" \
 && echo "spark.sql.session.timeZone UTC" >> "${SPARK_HOME}/conf/spark-defaults.conf" \
 && cat "${SPARK_HOME}/conf/spark-defaults.conf"
USER ${NB_UID}

# Téléchargement du connecteur à la construction, pas à chaque lancement
RUN export PYTHONPATH="${SPARK_HOME}/python:$(ls ${SPARK_HOME}/python/lib/py4j-*-src.zip)" \
 && python -c "from pyspark.sql import SparkSession; SparkSession.builder.master('local[1]').getOrCreate().stop()"

WORKDIR /app
