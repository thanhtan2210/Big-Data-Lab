# Lab 1 – Kafka và Spark SQL

Đọc 3 topic `ratings`, `movies`, `tags` từ cụm Kafka 3 broker và trả lời 4 câu hỏi:

1. Kết nối cụm 3 broker.
2. Tìm lỗi định dạng khi đọc dữ liệu, giải thích nguyên nhân và cách xử lý.
3. Top 5 phim có điểm trung bình cao nhất (phim có **hơn** 30 lượt đánh giá).
4. 5 tag gắn với điểm trung bình thấp nhất, và kết quả đó có đáng tin không.

## Luồng xử lý

```
Kafka topic ──read_topic──► (key, value: binary, topic, partition, offset, ...)
                               │  show_raw_format: chỉ ra value là mảng byte
                               ▼
                      decode: binary → JSON string → from_json → try_cast
                               ▼
                      drop_invalid: thiếu khoá, rating ngoài 0.5–5, tag rỗng
                               ▼
                      dropDuplicates theo khoá tự nhiên
                               ▼
        ┌──────────────────────┴───────────────────────┐
  movie_statistics → top_movies             normalized_movie_tags → tag_statistics
     (câu 3)                                  → lowest_rated_tags → analyse_worst_tags
                                                 (câu 4)
```

## Các file

| File | Nội dung |
|------|----------|
| `lab01.py` | Bài làm. Mỗi bước là một hàm, `main()` gọi theo thứ tự câu hỏi. |
| `push_to_kafka.py` | Nạp MovieLens vào cụm Kafka tự dựng (tạo lại topic, ghi JSON, đối chiếu số bản ghi). |
| `compose.yml` | 3 broker Kafka (profile `kafka`) và container Spark (profile `spark`). |
| `Dockerfile` | Image Spark 4.1.0 + `kagglehub`, `confluent-kafka`. |
| `lab01_output.txt` | Kết quả chạy thật. |
| `prototype/` | Mã tham khảo ban đầu, giữ nguyên không chỉnh sửa. |

## Cách chạy

```bash
docker compose --profile kafka up -d                         # bật 3 broker
docker compose run --rm spark python3 push_to_kafka.py       # nạp dữ liệu (một lần)
docker compose run --rm spark python3 -u lab01.py > lab01_output.txt
```

Chạy trên cụm của lớp: đặt `BOOTSTRAP=10.1.1.10:30090,10.1.1.27:30091,10.1.1.203:30092`.

## Kết quả chính

- 3 broker hoạt động; mỗi topic có 3 partition.
- `ratings` 100 836, `movies` 9 742, `tags` 3 683 bản ghi; không có bản ghi hỏng hay trùng.
- Top 1: *Shawshank Redemption* – 4.429 điểm, 317 lượt.
- 5 tag thấp nhất (`symbolic`, `stage`, `tokyo`, `snl`, `jungle`) đều chỉ gắn với 1 phim,
  nên **không** đủ cơ sở kết luận rằng tag làm phim bị đánh giá thấp.
