# Lab 2 – Spark Structured Streaming

Đọc `Lab1_ratings` và `Lab1_tags` dạng **stream** (100 bản ghi mỗi trigger 5 giây),
`Lab1_movies` dạng bảng tĩnh, và làm 4 bài:

| Bài | Nội dung | Kỹ thuật | Chế độ xuất |
|-----|----------|----------|-------------|
| `ex1` | Đọc stream, ép kiểu theo schema | `readStream`, `maxOffsetsPerTrigger`, `foreachBatch` | append |
| `ex2` | Thể loại nào đang được đánh giá nhiều nhất | static-stream join + `explode` | complete |
| `ex3` | Top 3 phim mỗi cửa sổ 5 phút | watermark 10 phút + `window` + `dense_rank` trong `foreachBatch` | complete |
| `ex4` | Ghép tag với rating của cùng phim | stream-stream join | append |

## Luồng xử lý

```
Lab1_movies ──spark.read──────────► movies (bảng tĩnh, cache)
Lab1_ratings ─readStream (100/trigger)─► decode ─► + eventTime ─► ratings (stream)
Lab1_tags ────readStream (100/trigger)─► decode ─► + tagTime   ─► tags    (stream)
                 │
                 └─ load_sources() tạo một lần, gói trong dataclass Sources,
                    rồi truyền cho ex1..ex4
```

Mỗi bài là một streaming query, chạy `RUN_SECONDS` giây (mặc định 30) rồi dừng;
`run_for_a_while` in batch cuối, watermark và số dòng bị watermark loại.

## Chuẩn bị dữ liệu

Topic `Lab1_*` phải có **1 partition** và được ghi **theo thứ tự thời gian**, để luồng
giống dòng sự kiện thật (chạy trong thư mục `lab1`):

```bash
docker compose run --rm -e TOPIC_PREFIX=Lab1_ -e ORDER_BY_TIME=1 -e NUM_PARTITIONS=1 \
    spark python3 push_to_kafka.py
```

## Cách chạy

```bash
# trong thư mục lab2, cụm Kafka của Lab 1 phải đang chạy
docker compose run --rm spark python3 -u lab02.py all > lab02_output.txt
docker compose run --rm spark python3 -u lab02.py ex3            # chỉ một bài
docker compose run --rm -e RUN_SECONDS=60 spark python3 -u lab02.py ex2
```

## Lưu ý khi đọc kết quả

- Số batch phụ thuộc tốc độ máy: máy bận thì trong 30 giây chạy được ít batch hơn, nhưng
  nội dung từng batch không đổi vì mỗi batch luôn là 100 bản ghi kế tiếp.
- Dữ liệu năm 1996 rất thưa so với cửa sổ 5 phút nên hầu hết `cnt = 1`; thứ hạng khi đó do
  tiêu chí phụ `movieId` quyết định.
- Ở chế độ `complete`, watermark không dọn state; nó chỉ có tác dụng ở `update`/`append`.
