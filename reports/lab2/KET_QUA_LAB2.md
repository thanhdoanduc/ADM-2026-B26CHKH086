# Lab 02: kết quả chạy (B26CHKH086)

**Dữ liệu:** `data/raw/hour.csv` là **dữ liệu mô phỏng** (seed=2026), không phải dữ liệu thật. Schema mô phỏng theo UCI Bike Sharing: Fanaee-T, H. (2013), DOI 10.24432/C5W894, CC BY 4.0.

## Đối soát

| Kiểm chứng | Kết quả |
|---|---|
| source_rows / bronze_rows | 17.544 / 17.544 |
| Số phân vùng yr/mnth | 24 |
| scale_demo 10× | 175.440 dòng, 5,34 MB |
| scale_demo 15× | 263.160 dòng, 7,68 MB |
| Streaming | 4 file × 30 sự kiện, nhận 120/120 |

Dung lượng là tổng các file `.parquet`. Dữ liệu nhân bản không đủ để đánh giá hiệu năng Spark cluster thực.

## maxFilesPerTrigger

| Cấu hình | File mỗi micro-batch |
|---|---|
| 1, mỗi file cách nhau 2,5 s (mẫu) | 1, 1, 1, 1 |
| 2, mỗi file cách nhau 2,5 s | 1, 1, 1, 1 |
| 2, phát dồn (EMIT_DELAY=0) | 2, 2 |

`maxFilesPerTrigger` là giới hạn trên. Khi producer phát chậm hơn chu kỳ trigger (2 s), mỗi trigger chỉ thấy 1 file mới. Chỉ khi file dồn lại thì giới hạn 2 mới có tác dụng.

## Truy vấn tự chỉnh sửa (`scripts/lab2_group.py`)

- Theo giờ: cao nhất là **17h, AVG(cnt) = 250,81**.
- Theo thời tiết: cao nhất là **weathersit = 1, AVG(cnt) = 152,37** (mức 2: 130,23; mức 3: 111,08).

Các quy luật này do công thức sinh dữ liệu trong `generate_data.py` tạo ra, không phải phát hiện về hành vi thật.

Biểu đồ: `figures/avg_by_hr.png`, `figures/avg_by_weathersit.png`.

## Partition pruning

Physical plan có `PartitionFilters: [..., (yr = 0), (mnth = 1)]`. Spark chỉ đọc thư mục `yr=0/mnth=1`, bỏ qua 23 phân vùng còn lại nên đọc ít dữ liệu hơn.

## Batch và streaming

1. Batch xử lý một tập dữ liệu hữu hạn đã có sẵn rồi kết thúc. Streaming xử lý dữ liệu đến liên tục theo từng micro-batch và chạy cho tới khi bị dừng.
2. Ở bài này, batch ghi đè toàn bộ đầu ra (`mode=overwrite`), còn streaming chỉ ghi thêm phần mới và phải theo dõi file nào đã xử lý.

**Checkpoint** lưu offset và các batch đã commit. Khi khởi động lại với cùng checkpoint, Spark tiếp tục từ chỗ dở và không xử lý lại file đã commit. `lab2_stream.py` xóa checkpoint mỗi lần chạy để demo tái lập, nên bài này **chưa kiểm thử restart**.

## Phần mã

- Có sẵn trong starter: `lab2_batch.py`, `lab2_query.py`, `lab2_stream.py`.
- AI viết hoặc sửa: biến `REPLICAS`, `MAX_FILES`, `EMIT_DELAY`, log micro-batch, `lab2_group.py`, `chart.py`, và bản ghi chú này.
