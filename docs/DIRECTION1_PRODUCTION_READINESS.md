# Direction 1 — Kiểm kê và phê duyệt vận hành

Đợt này chuẩn bị đưa lịch sử đã kiểm chứng vào ứng dụng trên GKE `music`, project `api-youtube-271308`, zone `asia-southeast1-b`. Phép đo sử dụng namespace QA do runner sở hữu. Mọi quyết định ghi vào namespace ứng dụng được phê duyệt theo từng hành động.

## Kiểm kê trước khi ingest

`observe-dashboard-backfill.py` xác minh endpoint GKE, đọc checkpoint `/checkpoints/ingest`, đọc file biểu đồ trong commit log Parquet của Spark và đối chiếu phần đuôi của hai topic chart. Consumer gán partition trực tiếp và tắt auto-commit. Phần đời trước của Kafka có thể hết retention. Dữ liệu đã commit trong HDFS là bằng chứng chính cho các offset đó. Bản quan sát bị loại nếu checkpoint đổi query ID hoặc lùi batch.

```powershell
python scripts/observe-dashboard-backfill.py --scope APPROVED_CONTEXT.json --manifest out/direction1-expanded/merged/manifest.json --output out/rollout-observed
python scripts/publish-dashboard-backfill.py out/direction1-expanded/merged/manifest.json --dry-run --inventory out/rollout-observed/inventory.json --output out/rollout-review --country VN --country TH --country ID --max-periods 4 --max-records 80 --max-bytes 131072
```

Lệnh mặc định dry-run. `period-readiness.csv` ghi trạng thái cho từng source × country × period. Một kỳ đã nhập được xác nhận bằng đủ 20 hạng và định danh bài tương ứng trong một capture HDFS. Khi hai phía có metric thì giá trị phải khớp. Bản xuất từ lifecycle cũ có thể bỏ metric. Trường hợp đó chỉ đối chiếu sự hiện diện bằng hạng và định danh, và cần bằng chứng nguồn gốc trước khi đưa kỳ còn thiếu vào danh sách ghi. Capture thiếu, xung đột, checksum sai, có bằng chứng trong Kafka đang chờ hoặc quan sát không đầy đủ đều bị giữ lại để kiểm chứng.

Nhóm đầu là VN, sau đó TH và ID. Những nhóm sau lấy động từ `COUNTRY_MARKETS` và chạy với ngân sách tương tự. Không chia đôi một snapshot để vượt giới hạn đợt. Dùng cùng ledger SQLite bền vững cho mọi đợt của topic này. Tài liệu và báo cáo không chứa dữ liệu thẻ, credentials hay raw archive trong PR.

## Ngân sách, kiểm tra và rollback

- Đợt đầu tối đa 4 kỳ, 80 bản ghi và 128 KiB JSON, giới hạn 5 bản ghi/giây. Hard cap của CLI là 8 kỳ, 160 dòng và 256 KiB. Chọn nhóm sau khi đợt trước đối chiếu đầy đủ. Đợt kiểm kê hiện tại thấy HDFS raw nhân ba và Kafka `replication.factor=3`, `min.insync.replicas=2`. Dùng hệ số 3 để dự phòng dung lượng payload. Phần tăng thực tế còn phụ thuộc footer và số file Parquet, index ES và kích thước mỗi generation.
- Dừng trước khi gửi nếu Kafka chart lag vượt 200 offset, bất kỳ node đạt 80% CPU hoặc RAM, HDFS còn dưới 2 GiB, volume metadata NameNode dưới 256 MiB, ES có node dưới 2 GiB hoặc cluster không xanh, driver chưa Ready hoặc OOM trong 30 phút, checkpoint đổi ID, hay topic end offset thay đổi ngoài chính các offset đã ACK trong ledger. Lệnh chỉ ghi khi inventory còn hạn 10 phút, đúng UID namespace, đúng manifest và mã băm kế hoạch đã được phê duyệt.
- `--execute` cần `--scope`, `--inventory`, `--approval`, `--ledger` và `--output`. File quyền chỉ có bốn field `action=ingest-backfill-kafka`, `context=gke_api-youtube-271308_asia-southeast1-b_music`, `namespace=music` và `plan_sha256` của đợt được duyệt. Producer dùng ID ổn định, ACK all, idempotence Kafka và kê rõ trạng thái pending/acked. Giữ file quyền độc lập và chỉ tạo sau phê duyệt của người dùng.
- Sau gián đoạn, tiếp tục cùng kế hoạch còn hạn chỉ khi topic end offsets nối đúng dải ACK đã ghi, không có ACK chưa xác định. Nếu timeout để lại pending, người vận hành đối chiếu Kafka và HDFS trước khi cập nhật ledger. Nếu inventory hết hạn hoặc có producer khác ghi, làm mới kiểm kê và duyệt lại đợt. Không tua checkpoint để thử lại.
- Sau mỗi đợt, chạy observer mới rồi dùng `--postflight --ledger … --inventory … --output …` với manifest tương ứng. Đối chiếu đủ ID, topic/partition/offset và vị trí checkpoint. Chỉ chuyển sang đợt sau khi tất cả ACK đạt `HDFS_VERIFIED`. Nếu cần dừng, giữ nguyên HDFS raw đã nhập và alias đang phục vụ. Nếu cần phục hồi view, chuyển alias nguyên tử sang generation đã kiểm chứng hoặc khôi phục revision API theo runbook. Đối chiếu generation, ba API và dữ liệu mới sau mỗi lần công bố.

## Điều kiện bật lịch Batch

Trước khi chạy lịch, đối chiếu checksum ConfigMap mà CronJob mount với phiên bản đã qua QA. Khi Batch runtime đủ điều kiện, chạy manual Job có giới hạn, kiểm tra Job hoàn thành, parity, generation trước và sau cùng khả năng chuyển alias về generation trước. Dùng retention dry-run với scope view; cần hai generation đọc được trước khi đánh giá rollback alias. Giám sát lỗi Job, tuổi generation, Kafka lag, CPU, RAM, dung lượng HDFS/ES và lock. Đối chiếu lịch của `batch-views` và `batch-similarity` để giảm xung đột thời điểm với Streaming.

### Đóng gói phiên bản và staging

```powershell
python scripts/package-batch-insights.py --namespace music --output batch-artifact.json
```

Lệnh render cục bộ tạo ConfigMap immutable theo checksum và CronJob suspend trỏ vào đúng tên đó. Kiểm tra danh sách file, checksum, namespace, context và diff trước khi apply. `submit.sh` dừng trước Spark nếu thiếu dependency hoặc hash lệch. Giữ ConfigMap hiện tại, xuất CronJob YAML hiện tại để có thể khôi phục volume reference, args, environment và lịch sau phê duyệt. Sau khi đồng bộ artifact, CronJob ứng dụng tiếp tục suspend trong lúc xác minh Job thủ công.

1. Trước khi dựng ứng viên, lưu alias, manifest, số document, timestamp/kỳ nguồn và kết quả của ba API trên generation A. Kiểm tra HDFS `_SUCCESS`, đủ dung lượng lưu A, B và thư mục tạm. Dùng khóa publish trong scope `/views/dashboard`.
2. Chạy Job độc lập từ artifact đã duyệt với `--stage --retention dry-run` và run ID riêng để dựng B từ raw đã commit. Alias tiếp tục trỏ A. Kiểm tra Parquet, manifest, số document và các kỳ mới trong B.
3. Dùng phiên bản FastAPI hiện tại trong QA hoặc một tiến trình preview được cấp quyền chỉ đọc B bằng hàm `materialized_insights.read`. So các field của Thứ hạng, Bản đồ và Playlist với A và kết quả mong đợi của các kỳ mới. Lưu bằng chứng cùng đúng index và mã băm artifact.
4. Sau khi kiểm tra đạt và được duyệt publish, dùng Job độc lập cùng artifact với `--activate-staged <index-B> --expected-active <index-A> --retention dry-run`. Job kiểm lại A đang active, manifest A/B, B đã stage chống A, HDFS commit, index B bị khóa ghi và số document trước khi chuyển alias nguyên tử.
5. Kiểm tra API trực tiếp đang phục vụ B. Nếu lệch, dùng Job cùng artifact với `--rollback-to <index-A>` và kiểm tra ba API lại. Giữ A và B, kiểm tra retention dry-run. Sau lỗi ghi ES hoặc manifest không hợp lệ, đối chiếu alias và generation trước khi chạy lại.

Mức dự phòng ban đầu là 50 MiB HDFS và 50 MiB ES mỗi generation, ngưỡng free tối thiểu 2 GiB cho rollout. Đối chiếu kích thước thật ở lần thử. Manifest DS giới hạn driver 1.400 MiB, request 1 GiB, CPU limit 1 core và 1 core executor Spark, Job timeout 1.800 giây, backoff 0. Dùng phép đo QA và thời gian Job thực tế trước khi duyệt giờ chạy. Lịch 55 phút mỗi 3 giờ gần Batch Similarity lúc phút 40 và Batch Views lúc phút 10 giờ kế tiếp. `Forbid` chỉ áp dụng cho cùng một CronJob. Kiểm tra Job đang hoạt động và worker còn core khi chọn lượt manual đầu, đề xuất đổi lịch sau khi có telemetry về chồng lấn.

Driver ghi mẫu `DRIVER_MEMORY` gồm memory cgroup, JVM heap/non-heap, Python RSS và GC, cùng số dòng/byte state theo query nếu Spark cung cấp. Nếu OOM tái diễn, lưu các mẫu trước restart, trạng thái cgroup, cùng logs và checkpoint. Các khóa checkpoint vẫn dùng nguyên tên khi chuyển sang bản có telemetry.

| Phê duyệt | Hành động cụ thể |
|---|---|
| 1 | Nhập một đợt backfill vào Kafka/HDFS ứng dụng theo mã băm kế hoạch |
| 2 | Công bố một generation Batch mới của ứng dụng |
| 3 | Bật lịch `batch-insights` của namespace `music` |
| 4 | Chạy retention apply trên các generation thuộc ứng dụng |
| 5 | Merge PR #2 vào `dev` |

Mỗi phê duyệt chỉ bao phủ dòng tương ứng. Hướng dẫn khôi phục phiên bản nằm tại [Triển khai và khôi phục Batch Analytics](BATCH_DEPLOYMENT_AND_ROLLBACK.md).
