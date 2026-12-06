# Batch Analytics của Music Pulse

## Đường đi của dữ liệu

Trước đây, FastAPI đọc lịch sử từ Elasticsearch rồi tính kết quả của ba tab ngay trong request. Luồng mới đọc Parquet đã commit từ HDFS bằng Spark Batch, tính trước các biểu diễn dưới đây, rồi ghi Parquet và Elasticsearch riêng theo phiên bản.

```text
Crawler → Kafka → Spark Streaming (ingest_raw) → HDFS /datalake/raw
                                                  ↓
                                            Spark Batch Analytics
                                                  ↓
                              HDFS Parquet + index Elasticsearch theo phiên bản
                                                  ↓
                                       FastAPI → Music Pulse Dashboard
```

| View | Spark tính trước | FastAPI xử lý theo bộ lọc |
|---|---|---|
| `lifecycle` | Kiểm tra snapshot, gom theo nhóm BXH, giữ lịch sử hạng và định danh kỳ | Chọn quan sát phù hợp cửa sổ và áp dụng quy tắc xu hướng cho bài |
| `country` | Điểm xếp hạng theo nguồn/ngày, số nguồn, metadata và các phiên bản khi có capture đến muộn | Lấy bản hợp lệ tại ngày truy vấn, cộng điểm theo quốc gia, phân xử đồng điểm |
| `playlist` | Thành viên playlist theo lần chụp, ID, loại, vị trí, metadata và link | Hợp nhất playlist theo bài trong cửa sổ, chọn thông tin mới nhất |
| `chart_count`, `playlist_count` | Số bản ghi đầu vào theo thời gian | Trả số liệu tương ứng cửa sổ |

Input lấy từ `music.charts`, `music.country-charts` và `music.playlists` qua Parquet. Job chạy trên Spark master/workers hiện hữu và dùng Elasticsearch Spark connector. Batch Views và Batch Similarity cũ vẫn chạy theo cấu hình riêng. Tab Khán giả nói gì tiếp tục đọc bình luận Elasticsearch qua FastAPI.

Spark ghi Parquet theo `run_id`, kiểm tra ID, ghi index riêng kèm manifest, kiểm tra số document, khóa ghi index và đổi alias nguyên tử. API ghim một index cụ thể suốt request. Index chưa publish có thể tồn tại sau job lỗi và phục vụ việc điều tra. Các file backfill trong thư mục máy cá nhân thuộc luồng xác minh riêng.
