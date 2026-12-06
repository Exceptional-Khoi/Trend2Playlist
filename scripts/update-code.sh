#!/usr/bin/env bash
# Đóng gói code Python/HTML vào ConfigMap rồi khởi động lại các pod đang chạy để nhận code mới.
#   ./scripts/update-code.sh              # cập nhật + restart
#   ./scripts/update-code.sh --no-restart
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
NS=music
SHARED=(--from-file=shared/provinces.py --from-file=shared/textnorm.py)
cm() {
  local name=$1; shift
  kubectl -n "$NS" create configmap "$name" "$@" --dry-run=client -o yaml | kubectl apply --server-side --force-conflicts -f -
}
cm crawler-code --from-file=crawler/ "${SHARED[@]}"
VIEWS=(--from-file=shared/batch_insight_views.py --from-file=serving/insights.py)
cm spark-code --from-file=spark/ "${VIEWS[@]}" "${SHARED[@]}"
cm serving-code --from-file=serving/api.py --from-file=serving/comment_topics.py --from-file=serving/es_setup.py --from-file=serving/materialized_insights.py --from-file=serving/requirements.txt "${VIEWS[@]}" "${SHARED[@]}"
cm dashboard-static --from-file=serving/static/
# Earlier manual ConfigMap patches may own these keys, so apply alone can retain
# them even after the obsolete files are deleted from the source tree.
kubectl -n "$NS" patch configmap dashboard-static --type=merge \
  -p '{"data":{"index.html":null,"app.js":null,"style.css":null}}'

if [ "${1:-}" != "--no-restart" ]; then
  for r in deployment/speed-layer deployment/music-api statefulset/listener-sim; do
    kubectl -n "$NS" get "$r" >/dev/null 2>&1 && kubectl -n "$NS" rollout restart "$r"
  done
  echo "CronJob (crawler, batch) tự dùng code mới ở lần chạy kế tiếp."
fi
