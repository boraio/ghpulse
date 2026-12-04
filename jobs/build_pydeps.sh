#!/usr/bin/env bash
# Build build/pydeps.tar.gz: numpy for the Charmed Spark image's Python 3.10, which the image lacks and pyspark.ml needs.
# Ship it with a job: --archives build/pydeps.tar.gz#pydeps --conf spark.kubernetes.driverEnv.PYTHONPATH=./pydeps
# A stop-gap until a registry allows an image derived from Charmed Spark's (milestone 2, step 4).
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf build/np_wheel build/pydeps build/pydeps.tar.gz
pip download 'numpy==1.26.4' --python-version 3.10 --platform manylinux2014_x86_64 --only-binary=:all: --no-deps -d build/np_wheel
mkdir -p build/pydeps
(cd build/pydeps && python -m zipfile -e ../np_wheel/numpy-*.whl .)
tar czf build/pydeps.tar.gz -C build/pydeps .
echo "built build/pydeps.tar.gz"
