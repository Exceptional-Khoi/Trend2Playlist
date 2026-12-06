# Vận hành telemetry Spark Streaming

Phạm vi triển khai là Deployment `music/speed-layer` trên context `gke_api-youtube-271308_asia-southeast1-b_music`. Một replica với chiến lược `Recreate` bảo đảm driver cũ dừng trước khi driver mới mở cùng checkpoint. Lệnh khởi động kiểm checksum của ConfigMap immutable trước khi chạy Spark.

## Đóng gói và kiểm tra trước khi triển khai

1. Xác nhận context, project, namespace UID và owner của driver. Xuất Deployment, ConfigMap đang mount và tình trạng của bảy checkpoint. Giữ lại artifact đang chạy.
2. So SHA-256 của năm file cơ sở giữa ConfigMap và mount thật trong pod. Render bundle cục bộ bằng công cụ dưới đây. Công cụ so AST với code đang mount, giữ nguyên query, sink, settings checkpoint và module executor, rồi bổ sung telemetry và bốn tham số giữ metadata.
3. Tạo hai JSON patch có kiểm tra UID Deployment, một replica, chiến lược `Recreate`, args và tên ConfigMap trước khi ghi. Patch chỉ sửa args khởi động và ConfigMap volume reference. Chạy server-side dry-run cho ConfigMap, forward patch và chuỗi forward + rollback. Kết quả sau chuỗi phải khớp spec ban đầu.
4. Khi đã được duyệt đúng phạm vi, tạo ConfigMap immutable và áp dụng forward patch. Đối chiếu `STREAM_ARTIFACT`, đủ bảy query trong log, `DRIVER_MEMORY`, query IDs, offset đã commit và tình trạng API. Đọc Spark UI REST environment để xác minh các conf thực tế.

```powershell
python scripts/package-streaming-telemetry.py --live-config mount-before.json --output streaming-configmap.json
python scripts/watch-streaming-telemetry.py --namespace-uid <namespace-uid> --output snapshot.json
```

## Rollback có kiểm tra

Giữ bản backup Deployment và ConfigMap cũ. Nếu driver mới lỗi import, restart, sai checksum, thiếu query hoặc checkpoint lùi, dùng patch rollback đã dry-run. Patch khôi phục args và ConfigMap reference cũ trên đúng Deployment UID. Kiểm tra một driver Ready, các query IDs và offset của bảy checkpoint, lag và HTTP 200 sau rollback.

```powershell
kubectl --context gke_api-youtube-271308_asia-southeast1-b_music -n music patch deployment speed-layer --type=json --patch-file rollback-patch.json
kubectl --context gke_api-youtube-271308_asia-southeast1-b_music -n music rollout status deployment/speed-layer --timeout=5m
```

## Quan sát theo thời hạn

Watcher chỉ dùng thao tác đọc. Log Spark được lấy qua Kubernetes. Mỗi năm vòng lấy checkpoint HDFS đã commit, Kafka end offsets, health và tải node/workload. Watcher dừng khi hết thời hạn hoặc phát hiện namespace UID đổi. Dùng file JSONL mới cho mỗi lần chạy.

```powershell
python scripts/watch-streaming-telemetry.py --namespace-uid <namespace-uid> --duration-minutes 1440 --interval-seconds 120 --output observation.jsonl
python scripts/plot-streaming-telemetry.py --watch observation.jsonl --before previous-monitoring-summary.json --baseline preflight.json --out plots
```

Đối chiếu RAM hiện tại và peak với limit. Watcher ghi các mốc 80%, 90% và 95%. Tạm dừng tải tùy chọn nếu chạm 95%. Đọc số liệu JVM heap used/committed, RSS, buffer pools, cgroup anon/file và GC theo từng thời điểm. JVM RSS bao gồm vùng heap và native nên các phép đo có phần chồng nhau. Heap giảm sau một khoảng có GC là dấu hiệu đã thu hồi object trong khoảng lấy mẫu. Cần dữ liệu chi tiết hơn để suy ra nguyên nhân tại thời điểm OOM.

So sánh trigger duration theo query và batch có input. `addBatch` bao gồm xử lý và sink, vì vậy phải lấy thêm metric riêng nếu cần quy trách nhiệm cho Elasticsearch hoặc HDFS. Khi phiên bản mới qua ít nhất một Job Batch cũ, ba kỳ crawl và đủ cửa sổ quan sát, mới đánh giá các gate về backfill và Batch publish. Giữ bằng chứng theo offset và đường sink thực tế của từng topic.
