# Hợp đồng dữ liệu của Batch Views

| Phần | Quy tắc |
|---|---|
| Input | HDFS Parquet có `topic`, `value` JSON, `partition`, `offset` khi sẵn có. Batch chuẩn hóa `chart_entry` và `playlist_item`. |
| Kafka replay | Bản ghi có offset hợp lệ được khử trùng theo `(topic, partition, offset)`. |
| Khóa phiên bản | `run_id` định danh thư mục Parquet và index Elasticsearch tương ứng. |
| Khóa document | SHA-256 từ loại view và khóa nhóm tương ứng. Lifecycle gom theo nhóm BXH và ngày hiệu lực. Country gom theo nước, ngày BXH và ngày bắt đầu hiệu lực. Playlist dựa vào nguồn, playlist ID và mốc crawl. |
| Snapshot BXH | So khớp kích thước, tính liên tục của hạng và định danh bài duy nhất. Giữ riêng các capture còn thiếu. |
| Kỳ BXH | `source_period` là ngày của kỳ do nguồn xác nhận. Kỳ tuần lưu ngày kết thúc khi đã xác minh. Lịch sử giữ `crawled_at` thực tế. Các file backfill xác thực dùng ngày nguồn để tra cứu lịch sử và giữ riêng ngày crawl. |
| Kỳ chưa xác định | Có thể hiện trong lịch sử Lifecycle dưới dạng quan sát. Việc suy ra xu hướng cần từ ba kỳ xác định, và trạng thái rời BXH cần capture đầy đủ. Country giữ quy tắc tương thích của API cũ với một số bảng realtime. |
| Quốc gia | Chọn điểm cao nhất của bài theo nguồn/ngày, chia cho số nguồn có BXH trong ngày và lấy trung bình các ngày có dữ liệu. Chênh lệch số thực dưới độ chính xác 12 chữ số thập phân được xử lý theo cùng quy tắc đồng điểm ở hai chế độ. |
| Khoảng thời gian | API có `as_of` và `days`, kết thúc ngày UTC, vẫn thực thi bộ lọc của feature tương ứng. Country version áp dụng khoảng hiệu lực nửa mở. |
| Phục vụ | `materialized` trả `data.mode`, `data.version` và dữ liệu cùng hợp đồng hiện hành. View hoặc alias thiếu trả HTTP 503. Truy vấn vượt giới hạn view trả 422. |

Phép so sánh API dùng toàn bộ nội dung dòng. Thứ tự danh sách BXH của bảng quốc gia được chuẩn hóa để đối chiếu, và phép đo so sánh điểm làm tròn ở 10 chữ số thập phân. Giới hạn của dashboard và giới hạn dữ liệu thí điểm được ghi trong báo cáo kiểm thử.
