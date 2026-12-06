# Triển khai và khôi phục Batch Analytics

Môi trường kiểm chứng là cụm `music`, zone `asia-southeast1-b`, project `api-youtube-271308`. Cần xác minh Kubernetes context trước mỗi lần thao tác và chọn namespace có Spark, HDFS và Elasticsearch tương ứng.

1. Đóng gói `spark/batch_insights.py`, `spark/jobs_common.py`, `spark/submit.sh`, `shared/batch_insight_views.py` và `serving/insights.py` vào ConfigMap Spark theo phiên bản. Đóng gói code FastAPI và các dependency Python vào ConfigMap API theo phiên bản. Manifest có cấu hình CPU, RAM, timeout, `concurrencyPolicy: Forbid` và TTL cho Job đã kết thúc.
2. Tạo `batch-insights` từ `k8s/43-batch-insights.yaml`, đối chiếu tên ConfigMap và giữ `suspend: true` trong giai đoạn kiểm thử. Dùng một Job độc lập từ CronJob. Dòng log `BATCH INSIGHTS DONE` báo phiên bản, đường dẫn Parquet, số document và trạng thái kích hoạt.
3. Kiểm tra alias qua Elasticsearch `GET /_alias/music-insights-batch-active` và manifest của index đích. Chuyển `INSIGHT_BACKEND=materialized` sau khi so sánh thử API. Kiểm tra `/api/health` và `data.version` trên ba endpoint `/api/insights/{lifecycle,countries,playlists}`.
4. Khôi phục API nhanh bằng Deployment revision trước đó, với ConfigMap phiên bản tương ứng, hoặc chuyển mode trở về `elasticsearch` trên bản code hiện tại. Khi muốn dùng lại một thế hệ Batch cũ, kiểm tra schema và manifest của index trước rồi cập nhật alias nguyên tử bằng một yêu cầu Elasticsearch. Chỉ một index được làm đích active.
5. Trước khi bật lịch thường xuyên, đặt chính sách dung lượng và giữ phiên bản cho cả Parquet lẫn Elasticsearch. Giữ ít nhất một thế hệ đã xác minh để rollback. Kiểm tra nhịp làm mới với tốc độ ingest và báo tuổi của dữ liệu dựa trên `published_at`.

Các tài nguyên đã kiểm chứng và trạng thái cập nhật dashboard thực tế nằm trong báo cáo xác minh. Dữ liệu lịch sử tải cục bộ nằm ngoài Job công bố dashboard.

### Vận hành bản đã đóng gói theo phiên bản

Dashboard của đợt thử này dùng ConfigMap API theo phiên bản để revision trước có thể khôi phục độc lập. Khi phát hành bản tiếp theo, đối chiếu volume `code` trong Deployment và thay bằng ConfigMap phiên bản mới của lần phát hành. Chạy script cập nhật ConfigMap tên mặc định sẽ cập nhật các manifest mặc định và có thể chưa cập nhật code của Deployment đang trỏ vào tên phiên bản. Spark Analytics có ConfigMap riêng, sử dụng trong CronJob mới.

## Backfill lịch sử và phạm vi thị trường

Danh sách mặc định và biến môi trường `COUNTRY_MARKETS` được dùng chung bởi crawler và backfill. Pilot chỉ xuất dữ liệu VN. Manifest luôn kiểm kê toàn bộ thị trường được cấu hình, và phân biệt thị trường có kỳ đã xác minh với thị trường có file xuất cục bộ. Giai đoạn mở rộng dùng `--market-offset` và `--market-limit` để chia nhỏ lượt, sau khi Spark xác minh chuỗi pilot. Các tệp và manifest cũ có thể được nhập bằng `--archive` để tránh crawl lại. Giữ giá trị `crawled_ms` khi xuất lại.

```bash
python scripts/backfill-dashboard-history.py --stage pilot --hdfs-export <inventory.json> --archive <archive> --output out/direction1
python scripts/validate-backfill-spark.py out/direction1/manifest.json --output out/direction1/spark-validation.json
python scripts/publish-dashboard-backfill.py out/direction1/manifest.json --dry-run --country VN
```

Lệnh mặc định kiểm tra file. Để xác định kỳ thực sự cần ingest, cung cấp inventory mới từ HDFS và Kafka. Chế độ ghi yêu cầu duyệt riêng mã băm của đợt, ledger bền vững và scope ứng dụng xác thực. Quy trình kiểm kê, giới hạn tài nguyên, resume và postflight nằm trong [Direction 1 — kiểm kê và phê duyệt vận hành](DIRECTION1_PRODUCTION_READINESS.md).

Kworb còn công bố hạng và lượt stream theo quốc gia, ngày hoặc tuần trên từng trang bài hát. Dùng lệnh sau để dựng lại Top 20 Việt Nam. Quy trình chỉ nhận một kỳ khi hạng 1–20 thuộc 20 ID riêng, tách kỳ ngày và tuần. Nếu trang quốc gia trùng kỳ, runner đối chiếu cả hạng, ID và lượt stream với trang đó. Manifest lưu URL và checksum của từng nguồn.

```bash
python scripts/backfill-kworb-track-history.py --stage pilot --output out/kworb-vn-pilot
python scripts/validate-backfill-spark.py out/kworb-vn-pilot/manifest.json --output out/kworb-vn-pilot/spark.json
python scripts/backfill-kworb-track-history.py --stage full --validation out/kworb-vn-pilot/spark.json --track-cache out/kworb-vn-pilot/source/VN --output out/kworb-vn-full
python scripts/validate-backfill-spark.py out/kworb-vn-full/manifest.json --output out/kworb-vn-full/spark.json
```

Các lượt kiểm tra nước khác nhận `--country` từ `COUNTRY_MARKETS` và cần bằng chứng Spark đủ 30 kỳ VN. Dùng lại thư mục `--track-cache` để giảm truy cập. Thu lại manifest từ kiểm kê HDFS và archive trước khi xuất file gửi cho QA. Một kỳ có đủ file cục bộ và kỳ đã vào Kafka/HDFS là hai trạng thái riêng.

### Tích lũy các kỳ tương lai

Chạy collector định kỳ trên máy có Python và dependency của crawler. Thí dụ lịch 6 giờ một lần bằng cron hoặc Windows Task Scheduler. Dùng cùng một đường dẫn SQLite trên đĩa bền vững qua mọi lần chạy. Chia các thị trường trong cấu hình thành nhóm với `--market-offset` và `--market-limit`, giữ ngân sách request cho mỗi đợt và giãn giờ chạy giữa các nhóm.

```bash
python scripts/collect-dated-chart-snapshots.py --archive out/dated-charts.sqlite --country VN --export out/dated-charts
python scripts/collect-dated-chart-snapshots.py --archive out/dated-charts.sqlite --country VN --coverage-only
```

Collector lưu phản hồi gốc, SHA-256, ngày nguồn và thời điểm tải theo khóa `(nguồn, nước, loại kỳ, kỳ nguồn)`. Lượt trùng giữ bản đã ghi, thay đổi ở nguồn được báo `SOURCE_CHANGED` để kiểm tra trước khi thay dữ liệu. Báo cáo liệt kê từng ngày hoặc tuần còn thiếu. Nếu nguồn không đăng kỳ mới hoặc tác vụ không chạy trong thời gian nguồn còn hiển thị kỳ đó, dùng backfill để đối chiếu sau. Lệnh này ghi vào archive cục bộ và có thể xuất file JSONL cho luồng QA. Lịch của namespace `music` vẫn suspend trong phạm vi thử nghiệm hiện tại.

## Retention của các phiên bản Batch

- Các thao tác publish, rollback và cleanup cùng giữ khóa HDFS trên thư mục alias. Khi một driver bị dừng đột ngột giữa chừng, khóa có thể còn lại. Kiểm tra CronJob, Job, tiến trình Spark và alias trước khi xử lý khóa theo quy trình vận hành.
- `--retention dry-run` ghi danh sách và dung lượng, cùng các index đủ điều kiện dọn. `--retention-only --retention dry-run` chỉ lập danh sách. Tùy chọn này sử dụng khóa ngắn và không tạo generation mới.
- Chỉ chế độ `apply` dọn các generation đã commit Parquet, từng publish và đã rời alias tối thiểu 24 giờ. Alias đang phục vụ, phiên bản trước có thể rollback, các phiên bản gần nhất, các index có alias khác và các index trong `--protect-index` được giữ lại. Generation dang dở hoặc chưa có bằng chứng publish được ghi nhận riêng và cần đối chiếu thủ công.
- Dừng publish nếu dung lượng trống thấp hoặc số lượng/dung lượng version đạt giới hạn. Mức mặc định là 24 generation hoặc 2 GiB dữ liệu view đã lưu, và tối thiểu 256 MiB còn trống mỗi hệ lưu trữ. HDFS tính dung lượng đã nhân bản, Elasticsearch tính cả bản sao.
- Để rollback view, sử dụng job `batch_insights.py --rollback-to <index>` với cùng alias và HDFS root. Rollback chỉ nhận generation đã xác minh. Các thao tác đổi alias cần dùng cùng cơ chế khóa để giữ bất biến.
- Khi triển khai CronJob với ConfigMap phiên bản riêng, phải có `batch_retention.py` cùng các module Spark. Giữ chế độ dry-run và suspend cho tới khi có bằng chứng chạy thực tế, rollback và đủ dung lượng. `--retention apply` chỉ dùng khi policy đã được duyệt trên môi trường tương ứng.

## Xác minh trên GKE QA trước khi phát hành

Dùng tệp scope đã duyệt với project, cluster, zone, context, namespace và run ID trùng nhau. Runner kiểm tra dung lượng node hiện có, tạo dịch vụ riêng trong namespace QA, sử dụng storage tạm và kiểm kê ownership trước cleanup.

```bash
QA_FULL_HISTORY_MANIFEST="$(pwd)/out/kworb-vn-full/manifest.json" \
python scripts/run-cloud-tests.py gke-all --scope <approved-scope.json> \
  --case-id D1-E2E-002 --case-id D1-API-001 --case-id D1-SCALE-002 \
  --report-dir test_reports/direction1/recheck
```

Chạy `CR-003`, `D1-REC-001` và `D1-RET-001` với `gke-reliability` và `--allow-destructive` trên scope riêng. `D1-RET-001` tạo ba generation tổng hợp và truyền thời gian kiểm thử vào cleanup. Xem `retention-apply.json` để đối chiếu index, thư mục HDFS, active, rollback và dung lượng trước/sau. `D1-SCALE-002` giữ cùng tải và cùng cấu hình tài nguyên mỗi worker, kiểm tra executor thực thi task rồi đo Kafka lag, throughput, latency và tài nguyên. Runner chọn số worker mà quota cho phép.

```bash
python scripts/plot-direction1-scaleout.py test_reports/direction1/recheck/scale-out.json test_reports/direction1/recheck/SCALE_OUT.png
```

Khi đánh giá bật lịch ứng dụng, kiểm tra checksum bản đang phát hành, kết quả thử Job và rollback, dung lượng hiện có, tuổi dữ liệu và giới hạn API với khoảng ngày dự kiến. Báo cáo `test_reports/direction1/DIRECTION1_REPORT.md` ghi số đo và phạm vi QA.
