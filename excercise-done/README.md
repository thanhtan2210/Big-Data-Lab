# CO3137 – Big Data: bài làm Lab 1–4

Cả bốn lab dùng bộ dữ liệu **MovieLens small** (100 836 lượt đánh giá, 9 742 phim,
3 683 tag). Dữ liệu được đưa vào **Kafka**, rồi đọc lại bằng **Spark**.

```
MovieLens CSV ──push_to_kafka.py──► Kafka (3 broker) ──► Spark
                                     topic ratings / movies / tags         Lab 1, Lab 4
                                     topic Lab1_ratings / ...  (theo thời gian) Lab 2, Lab 3
```

| Lab | Chủ đề | Mã nguồn | Báo cáo |
|-----|--------|----------|---------|
| 1 | Kafka + Spark SQL: đọc, làm sạch, thống kê | [lab1/](lab1/README.md) | [docs/lab1](docs/lab1/main.pdf) |
| 2 | Spark Structured Streaming | [lab2/](lab2/README.md) | [docs/lab2](docs/lab2/main.pdf) |
| 3 | GraphFrames: in-degree, PageRank, motif | [lab3/](lab3/README.md) | [docs/lab3](docs/lab3/main.pdf) |
| 4 | Spark ML: phân loại, gom cụm, ALS | [lab4/](lab4/README.md) | [docs/lab4](docs/lab4/main.pdf) |

## Môi trường

- Spark 4.1.0 (PySpark) chạy `local[*]` trong container, image build từ `Dockerfile` của
  mỗi lab.
- Kafka 4.4.0, 3 broker chế độ KRaft, khai báo trong [lab1/compose.yml](lab1/compose.yml).
  Lab 2–4 dùng lại cụm này qua mạng Docker `big-data-lab1_default`. Tên mạng lấy từ tên thư
  mục của Lab 1 (trên server là `~/projects/big-data-lab1`); nếu đặt thư mục tên khác, sửa
  `networks.default.name` trong `compose.yml` của Lab 2–4 cho khớp.
- Địa chỉ broker lấy từ biến môi trường `BOOTSTRAP`, nên cùng mã nguồn chạy được trên cụm
  của lớp hoặc cụm tự dựng.

## Chạy nhanh

```bash
cd lab1
docker compose --profile kafka up -d                      # 1. bật cụm Kafka
docker compose run --rm spark python3 push_to_kafka.py    # 2. nạp topic ratings, movies, tags
docker compose run --rm -e TOPIC_PREFIX=Lab1_ -e ORDER_BY_TIME=1 -e NUM_PARTITIONS=1 \
    spark python3 push_to_kafka.py                        # 3. nạp topic Lab1_* (Lab 2, 3)
docker compose run --rm spark python3 -u lab01.py         # 4. chạy Lab 1
```

Các lab còn lại: xem README trong từng thư mục.

## Quy ước chung trong mã nguồn

- Mỗi file có thể chạy như script hoặc mở như notebook (các ô `# %%`).
- Tham số của đề (ngưỡng, số phim top, cửa sổ, seed…) là **hằng số viết hoa** ở đầu file.
- Mỗi câu hỏi là một hàm nhỏ có docstring; hàm `main()` gọi các hàm theo thứ tự câu hỏi.
- Dữ liệu từ Kafka luôn được giải mã theo cùng một cách:
  `value` (byte) → chuỗi JSON → `from_json` với mọi trường kiểu chuỗi → `try_cast` về kiểu
  đúng, nên một bản ghi hỏng chỉ thành `null` chứ không làm dừng chương trình.
- Kết quả chạy thật được lưu trong `labN/lab0N_output.txt`.
