#!/bin/bash
# Dùng chung cho mọi Spark driver chạy trong pod k8s (client mode, executor chạy trên spark-worker).
#   bash /opt/app/submit.sh <file.py> <tên-app> <số core tối đa>
# Biến môi trường lấy từ ConfigMap music-env: SPARK_MASTER, SPARK_PACKAGES, KAFKA_BOOTSTRAP, ES_NODES, DATA_BASE...
set -euo pipefail
APP_FILE=$1
APP_NAME=$2
CORES=${3:-2}
shift $(( $# < 3 ? $# : 3 ))
PY_FILES=/opt/app/provinces.py,/opt/app/textnorm.py,/opt/app/jobs_common.py
if [[ "$APP_FILE" == batch_insights.py || "$APP_FILE" == qa_retention.py ]]; then
  PY_FILES+=,/opt/app/batch_insight_views.py,/opt/app/insights.py,/opt/app/batch_retention.py
  for file in batch_insights.py batch_retention.py batch_insight_views.py insights.py jobs_common.py provinces.py textnorm.py; do
    [[ -s "/opt/app/$file" ]] || { echo "Missing Batch dependency: $file" >&2; exit 2; }
  done
  if [[ -n "${BATCH_ARTIFACT_SHA256:-}" ]]; then
    python3 - "$BATCH_ARTIFACT_SHA256" <<'PY'
from hashlib import sha256
import json
from pathlib import Path
import sys

root = Path("/opt/app")
expected = json.loads((root / "batch-checksums.json").read_bytes())
required = {"submit.sh", "batch_insights.py", "batch_retention.py", "jobs_common.py",
            "batch_insight_views.py", "insights.py", "provinces.py", "textnorm.py"}
if set(expected) != required:
    raise SystemExit("Batch checksum manifest is missing required files")
fingerprint = sha256(json.dumps(expected, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
if fingerprint != sys.argv[1]:
    raise SystemExit("Batch artifact SHA-256 differs from the Job declaration")
for filename, digest in expected.items():
    if sha256((root / filename).read_bytes()).hexdigest() != digest:
        raise SystemExit(f"Batch dependency checksum mismatch: {filename}")
print(f"Batch artifact verified: {fingerprint}", flush=True)
PY
  fi
fi
export HOME=/tmp PYSPARK_PYTHON=python3
exec /opt/spark/bin/spark-submit \
  --master "$SPARK_MASTER" --deploy-mode client --name "$APP_NAME" \
  --driver-memory "${DRIVER_MEMORY:-600m}" \
  --conf spark.driver.host="$POD_IP" --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.port=7078 --conf spark.blockManager.port=7079 \
  --conf spark.cores.max="$CORES" --conf spark.executor.cores=1 \
  --conf spark.executor.memory="${EXECUTOR_MEMORY:-512m}" \
  --conf spark.sql.shuffle.partitions="${SHUFFLE_PARTITIONS:-6}" \
  --conf spark.jars.ivy=/tmp/.ivy2 --packages "$SPARK_PACKAGES" \
  --conf spark.hadoop.dfs.replication="${HDFS_REPLICATION:-2}" \
  --conf spark.sql.streaming.minBatchesToRetain=20 \
  --conf spark.ui.retainedJobs=100 --conf spark.ui.retainedStages=200 \
  --conf spark.sql.ui.retainedExecutions=100 --conf spark.sql.streaming.numRecentProgressUpdates=50 \
  --conf spark.executorEnv.TZ_NAME="${TZ_NAME:-Asia/Ho_Chi_Minh}" \
  --py-files "$PY_FILES" \
  "/opt/app/$APP_FILE" "$@"
