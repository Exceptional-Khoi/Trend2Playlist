# Music Pulse · Bàn giao Direction 1

**Ngày bàn giao 06/12/2026 · giờ Việt Nam.** Dashboard trên máy demo mở tại [http://127.0.0.1:8000](http://127.0.0.1:8000). URL đi qua port-forward của service GKE và chỉ hoạt động trên máy đang chạy lệnh.

## A. Đối chiếu yêu cầu giảng viên

| Yêu cầu | Kết quả thực hiện | Bằng chứng | Trạng thái |
|---|---|---|---|
| Building and installing a Big Data Architecture | Crawler, Kafka, Spark Streaming/Batch, HDFS, Elasticsearch và FastAPI kết nối trong cùng pipeline. | Kiểm kê GKE, checkpoint và hai Job Batch. | PASS |
| Dashboard with charts | Trang chủ có đường thứ hạng và bản đồ. Các tab thứ hạng, playlist và bản đồ dùng kết quả từ Batch. | Ảnh browser và các phản hồi REST trong thư mục bằng chứng. | PASS |
| Data analysis | Phân loại quỹ đạo thứ hạng qua kỳ nguồn, tìm playlist chứa bài, so điểm xếp hạng theo thị trường. | So sánh đầu vào và các kết quả thực tế ở phần demo. | PASS |
| Kubernetes or Cloud | GKE Standard tại `asia-southeast1-b`, namespace `music`. CronJob chạy crawler và Batch. | Snapshot ba node và danh sách pod. Giữ nguyên cụm và node pool. | PASS |
| Emulate a distributed environment | Chạy Kafka nhiều broker, HDFS NameNode/DataNodes, Spark master và worker. | Ba node GKE hiện hữu và executor thật trong phép thử 1/2 worker. | PASS |
| Test scalability | Đã đổi 1 → 2 Spark workers và đối chiếu 600/600 sự kiện mỗi cấu hình. | Bảng thực nghiệm ở phần C. | PASS |
| Test fault tolerance | Đã thử restart thành phần và outage ES ở QA. Đã đo phục hồi thật qua OOM trên GKE ứng dụng. | Kafka ACK, offset HDFS/ES, API và số liệu phục hồi ở phần C. | PASS |

## B. Hệ thống bàn giao

| Lớp | Thành phần và dữ liệu |
|---|---|
| Thu thập | Python crawler qua CronJob. Dữ liệu đang dùng gồm BXH Spotify/Kworb, Apple Music, iTunes, Zing MP3 và các nguồn YouTube theo đường crawler tương ứng. |
| Truyền dữ liệu | Kafka nhận các bản ghi sự kiện. Đường ingest đã quan sát 27 partition. |
| Speed layer | Một Spark driver điều phối bảy query. Ghi raw Parquet vào HDFS, ghi raw insights và các view thời gian thực vào Elasticsearch theo đường của từng topic. |
| Master dataset | HDFS giữ Parquet gốc và checkpoint. Kiểm kê ở nhánh thu thập chỉ đọc dùng danh sách Parquet đã commit. |
| Batch layer | Spark dựng generation chứa ba nhóm view. HDFS giữ Parquet generation và ES giữ index versioned. |
| Serving | FastAPI đọc generation qua Elasticsearch alias và phục vụ UI. Trang bình luận đọc mẫu riêng từ `music-comments` rồi phân tích khi AI được cấu hình. |

- **Streaming.** Driver dùng request **1.536 MiB**, limit **2 GiB**, JVM heap 700m và ConfigMap `streaming-code-458d4fe67941b039`. Đã thay đúng một pod lúc 15:06:19. Cả bảy query ID được bảo toàn. `ingest_raw` commit **1197 → 1215**. Kafka lag tổng **1267 → 420**, chart lag **0** tại lần kiểm tra cuối. API **200**, ES **green**. Peak driver mới quan sát khoảng **1.508 MiB** trên 2.048 MiB, restart count **0**. [Cấu hình rollout và smoke](../test_reports/direction1/submission/memory-receipt.json) · [Snapshot hậu kiểm](../test_reports/direction1/submission/final-snapshot.json).
- **Archive và backfill.** Archive xác minh **412 kỳ tại 74/76 thị trường**, trong đó VN, TH, ID đều có 30/30 kỳ ngày và 4/4 kỳ tuần Spotify/Kworb. Trong đợt này đã gửi đúng **80 bản ghi** Việt Nam ngày 05–08/11, **75.628 byte**. Toàn bộ ACK khớp HDFS, bao gồm định danh, partition/offset và SHA-256 payload. Sau đợt này **188/412 kỳ** khớp trong HDFS và generation B. 224 kỳ còn lại nằm ngoài lô được duyệt. [Biên nhận 80 offset](../test_reports/direction1/submission/backfill-verified/postflight.json) · [Kiểm tra Top 20 của B](../test_reports/direction1/submission/batch-preview/result.json).
- **Dữ liệu và dung lượng đo được.** `music-insight-raw` có **61.493 document**. HDFS raw dùng **204.395.212 byte logic**, **606.451.000 byte sau nhân bản**. Thư mục dashboard views có **33.027.623 byte logic**. B chứa **2.399 document ES** gồm manifest, dùng **24.392.813 byte** trong ES. Parquet của riêng B dùng **10.289.470 byte logic**. [ES và hai generation](../test_reports/direction1/submission/product-b-active.json) · [Dung lượng HDFS](../test_reports/direction1/submission/hdfs-storage-final.txt).
- **Batch.** Job dựng B hoàn thành trong **125 giây**. Ba kết quả REST sau activate có SHA-256 khớp toàn bộ nội dung preview. Generation đang phục vụ là **`d1demo-20261206a`**, A `20261205144715-e7044c85` vẫn còn đọc được để rollback. CronJob đang bật với lịch **phút 55 mỗi 3 giờ**, múi giờ **Asia/Ho_Chi_Minh**, **Forbid**, retention **dry-run** và ConfigMap `batch-code-e0fdaffac025e0b3`. [Kiểm chứng API](../test_reports/direction1/submission/activation-parity.json) · [CronJob](../test_reports/direction1/submission/cron-enabled.json).
- **Git và artifact.** [PR #2](https://github.com/Exceptional-Khoi/Trend2Playlist/pull/2) từ `feat/batch-backfill-direction1` vào `dev`. Mã Streaming đã triển khai dựa trên commit `07e3552`. Hai thông số RAM trùng với manifest ở commit `fd8e0ee`. Batch artifact checksum `e0fdaffac025e0b3e4bbe59e9358ccfd32dd9e86a13ecb72b793f7d3dc495ba1` trùng bản đã qua QA. UI đang phục vụ có bộ chọn ngày gốc của trình duyệt và `insights.js` SHA-256 `80f61c8b327679d6b374e5cfd725a418401c0bd2c7ccc346facc4ed9092b659a`. Regression trước là **534 PASS, 58 SKIP, 0 FAIL**. Lượt kiểm tra liên quan trong đợt bàn giao có **40 PASS, 1 SKIP, 0 FAIL**. [Kết quả trình duyệt](../test_reports/direction1/submission/dashboard-smoke.json) · [JUnit](../test_reports/direction1/submission/targeted-junit.xml).

## C. Kết quả thực nghiệm

| Chỉ số GKE QA | 1 Spark worker | 2 Spark workers |
|---|---:|---:|
| Sự kiện kiểm chứng Kafka/HDFS | 600/600 | 600/600 |
| Throughput Kafka → HDFS | 13,96 event/s | 14,19 event/s |
| P95 từ quan sát ACK đến checkpoint | 26,047 giây | 26,219 giây |
| Lag Kafka cao nhất → cuối | 400 → 0 | 424 → 0 |
| Executor dùng để xử lý | 1 | 2 |

Hai executor ở cấu hình 2 worker đều chạy task. Phép thử tăng throughput khoảng 1,64% trong mức tải đã đo và cần thêm mẫu để kết luận về hệ số mở rộng. QA outage Elasticsearch đã đối chiếu cả ba Kafka ACK với HDFS/ES và lấy lại API 200 sau khoảng 117 giây. Trên ứng dụng GKE, sau lần Spark driver bị OOM, **472/472 offset** của tập đối chiếu xuất hiện trong HDFS và ES, payload SHA-256 khớp từng bản ghi. Giới hạn kết luận nằm trong các khoảng offset và kịch bản đã đo. [Báo cáo thí nghiệm](../test_reports/direction1/finalization/FINALIZATION_REPORT.md) · [Đối soát 472 offset](../test_reports/direction1/stabilization/live/offset-recovery-audit/offset-reconciliation.json).

## D. Kịch bản demo 5–7 phút

1. **30 giây** · Giới thiệu Music Pulse, câu hỏi bài nào đang lên và cách nghe khác nhau giữa các thị trường. Mở Trang chủ, chỉ Top 5 theo hạng và bản đồ.
2. **Một phút** · Mở Thứ hạng, đổi thời gian, tìm bài và mở lịch sử. Kỳ nguồn là ngày hoặc tuần của chính BXH. Đặt ngày **07/11/2026**, khoảng **7 ngày**, tìm **“dự báo thời tiết hôm nay mưa”**. Ba kỳ Spotify VN Top 20 có hạng **15 → 11 → 7**, UI hiện tăng hạng. Đổi đến 08/11 để thấy bài xuống hạng 8 và trạng thái chuyển sang dao động. Xem thêm **“Như Một Người Rừng”** với 1 → 1 → 1 và **“Bông Hoa Đẹp Nhất”** với 9 → 10 → 11 qua ba kỳ 06–08/11. Hoặc đặt 90 ngày đến 06/12 để xem các trạng thái rời BXH và thiếu lịch sử. Trạng thái rời bảng cần snapshot hoàn chỉnh. [Ảnh ví dụ tăng hạng](../test_reports/direction1/submission/screens/06-vi-du-tang-hang.png).
3. **Một phút** · Mở Playlist, bấm số playlist, xem nguồn, vị trí và link gốc. Ở cửa sổ 7 ngày đến 06/12 có **3.173 bài trong 36 playlist**. [Ảnh playlist](../test_reports/direction1/submission/screens/03-playlist.png).
4. **Một phút** · Mở Bản đồ, chọn VN và một thị trường khác. Giải thích điểm xếp hạng đã chuẩn hóa theo độ dài bảng và được tổng hợp theo nguồn, ngày. Ở cửa sổ này có **76 quốc gia** và kết quả VN là **SUPERCAR**. [Ảnh bản đồ](../test_reports/direction1/submission/screens/04-ban-do.png).
5. **30 giây** · Mở Khán giả nói gì?. Trình bày điều kiện cần để phân tích bình luận và trạng thái quan sát ở phần cuối báo cáo.
6. **Hai phút** · Mở GKE Workloads, chỉ nhóm Kafka/HDFS/Spark, rồi trình bày bảng 1/2 worker, thử nghiệm ES outage và bằng chứng phục hồi 472 offset.

Nếu port-forward đã tắt, chạy lại lệnh dưới đây trên chính máy mở trình duyệt.

```powershell
kubectl --context gke_api-youtube-271308_asia-southeast1-b_music -n music port-forward svc/music-api 8000:80 --address=127.0.0.1
```

## E. Hạn chế và điểm bàn giao

- **Bình luận · BLOCKED trên GKE hiện tại.** Tab tải và bộ lọc trả HTTP 200 với **0 bài có bình luận**. Index `music-comments` chưa có, các Job crawl gần nhất trả 0 comment và thất bại, backend chưa có khóa AI trong project đang bàn giao. Chưa gọi dịch vụ AI. Thí nghiệm giới hạn tối đa hai video công khai trên máy cục bộ cũng trả 0 mẫu hợp lệ. [Ảnh trạng thái thật](../test_reports/direction1/submission/screens/05-binh-luan.png) · [Chẩn đoán crawler](../test_reports/direction1/submission/comments-job-evidence.txt).
- **Ổn định trong phạm vi đã kiểm tra.** Đã dừng watcher cục bộ sau smoke theo phạm vi mới. Nguyên nhân cụ thể của lần OOM cũ vẫn chưa xác định. Lịch Batch đã bật và lần chạy tự động kế tiếp theo lịch là **15:55 ngày 06/12** nếu cụm còn hoạt động. [Biên nhận dừng watcher](../test_reports/direction1/submission/watcher-stop.json).
- **Git.** PR để review, chờ phê duyệt merge riêng. Bằng chứng raw, ledger và ảnh được lưu cục bộ ngoài Git.

| Thao tác | Phạm vi bàn giao | Trạng thái |
|---|---|---|
| Đổi RAM driver | Chỉ `music/speed-layer`, request 1.536 MiB, limit 2 GiB. Giữ nguyên checkpoint, Spark heap, query và số node. | Đã duyệt và áp dụng |
| Ingest | VN 05–08/11, 80/80 khớp HDFS, đúng SHA-256 `7c4d05ddc48809c9e833155d7863ee4f12a032506eced9aa3e8d6398b8a8f4a1`. | Đã duyệt và hoàn tất |
| Activate | B `d1demo-20261206a`, preview và ba API khớp sau chuyển. Giữ A. | Đã duyệt và hoàn tất |
| Bật CronJob Batch | Lịch giữ nguyên, retention dry-run. | Đã duyệt và bật |
| Dọn generation | Chỉ cấu hình dry-run cho ứng dụng. | Chưa chạy apply |
| Merge PR #2 | Vào `dev`, theo commit mới nhất trên PR. | Sẵn sàng duyệt |

Rollback Batch dùng Job lưu trong [artifact rollback về A](../test_reports/direction1/submission/batch-insights-demo-rollback-20261206.json). Khi cần dừng lịch, chuyển `music/batch-insights` về suspend trước khi rollback, rồi xác nhận ba API trả generation A. Rollback RAM dùng [patch đã dry-run](../test_reports/direction1/submission/memory-rollback.json) đối với đúng Deployment UID. Giữ các generation và checkpoints để đối chiếu.
