#!/usr/bin/env bash
#
# run.sh - convenience wrapper for running the spatial engine scripts.
# 
# Start by executing:
  # docker compose up -d
  # cd src && python fetch_data.py --full && cd ..
#
# Instead of typing the full docker exec + spark-submit incantation every
# time, just run one of:
#
#   ./run.sh verify_data
#   ./run.sh smoke_test
#   ./run.sh spatial_engine
#   ./run.sh streaming_hotspots
#   ./run.sh benchmark_cartesian
#   ./run.sh benchmark_broadcast
#
# It handles the Bitnami-image quirks so you don't have to remember them:
#   - rebuilds the nss_wrapper passwd/group files + LD_PRELOAD so Hadoop's
#     login can resolve a username (without this you get the cryptic
#     "invalid null input: name" Kerberos/UGI crash). doing it inline means
#     this works even right after the containers are recreated, when the
#     entrypoint's own nss setup isn't present in a fresh exec shell.
#   - points the Ivy cache at /tmp/.ivy2 (avoids the "basedir must be
#     absolute" error from an unset HOME)
#   - attaches the Sedona + GeoTools jars

set -euo pipefail

# script to run (default to smoke_test); works without a trailing ".py"
SCRIPT="${1:-smoke_test}"
SCRIPT="${SCRIPT%.py}"

JARS="/opt/bitnami/spark/custom_jars/sedona-spark-shaded-3.5_2.12-1.7.1.jar,/opt/bitnami/spark/custom_jars/geotools-wrapper-1.7.1-28.5.jar"

# streaming_hotspots runs forever and needs a TTY for live output + Ctrl+C;
# everything else runs to completion non-interactively
DOCKER_FLAGS="-u root"
if [ "$SCRIPT" = "streaming_hotspots" ]; then
  DOCKER_FLAGS="-u root -it"
fi

echo "==> Running $SCRIPT.py on the Spark cluster..."

docker exec $DOCKER_FLAGS spark-master bash -c "
  printf 'root:x:0:0:root:/root:/bin/bash\n' > /tmp/nss_passwd
  printf 'root:x:0:\n'                       > /tmp/nss_group
  export LD_PRELOAD=/opt/bitnami/common/lib/libnss_wrapper.so.0
  export NSS_WRAPPER_PASSWD=/tmp/nss_passwd
  export NSS_WRAPPER_GROUP=/tmp/nss_group
  export HADOOP_USER_NAME=root
  cd /opt/bitnami/spark/src && exec spark-submit \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --jars $JARS \
    $SCRIPT.py
"