#!/usr/bin/env bash
# Run a Spark job in local mode on this host: the spark-client snap's Spark 3.5.8 and Java 17, with this venv's Python
# (numpy<2 and setuptools from requirements-dev.txt). spark-client's own wrapper only submits to Kubernetes.
set -euo pipefail
SNAP=/snap/spark-client/current
PYSPARK_PYTHON="$(command -v python)" JAVA_HOME="$SNAP/usr/lib/jvm/java-17-openjdk-amd64" SPARK_HOME="$SNAP/opt/spark" \
  exec "$SNAP/opt/spark/bin/spark-submit" --master 'local[2]' --conf spark.ui.enabled=false "$@"
