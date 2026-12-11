# Lab 4 – Spark ML

Đọc 3 topic `ratings`, `movies`, `tags` và làm 4 bài học máy:

| Bài | Câu hỏi | Mô hình | Độ đo | Kết quả |
|-----|---------|---------|-------|---------|
| `ex1` | User có thích phim không? (rating ≥ 4) | `LogisticRegression` trong `Pipeline` | AUC | 0.7749 |
| `ex2` | Gom phim theo thể loại | `KMeans`, k = 5 và 10 | silhouette | k = 10: 0.3416 |
| `ex3` | Gợi ý phim | `ALS` (rank 10, regParam 0.1) | RMSE | 0.8802 |
| `ex4` (bonus) | Tinh chỉnh ALS | `CrossValidator` 3 fold, 6 bộ tham số | RMSE | 0.8783 (rank 10, regParam 0.2) |

## Luồng xử lý

```
load(ratings, movies, tags)  ──  genres "A|B" → genre_list ["A", "B"]
        │
        ├─ ex1: ratings ⋈ movies → label → Pipeline:
        │        StringIndexer → OneHotEncoder → CountVectorizer → VectorAssembler → LogisticRegression
        │
        ├─ ex2: movies → CountVectorizer (vector 0/1 thể loại) → KMeans → describe_clusters
        │
        └─ ex3: ratings → randomSplit 80/20 → ALS → RMSE, recommendForUserSubset
               └─ ex4: CrossValidator trên cùng tập train, so RMSE trên cùng tập test
```

Mọi bước ngẫu nhiên dùng `SEED = 42`, nên chạy lại cho cùng kết quả (chỉ thời gian khác).

## Cách chạy

```bash
# trong thư mục lab4, cụm Kafka của Lab 1 phải đang chạy
docker compose run --rm spark python3 -u lab04.py > lab04_output.txt   # cả 4 bài
docker compose run --rm spark python3 -u lab04.py ex1 ex2              # chọn bài
```

`ex4` tự chạy `ex3` trước vì cần dùng lại ALS, tập train/test và RMSE của nó. Toàn bộ mất
khoảng 15 phút trên máy 4 lõi, phần lớn là CrossValidator (18 lần huấn luyện).

## Ghi chú

- `coldStartStrategy="drop"`: bỏ các dòng test có user/phim chưa thấy khi huấn luyện, nếu
  không RMSE sẽ là `NaN`.
- Không dùng `nonnegative=True`: trên máy 4 lõi, một lần huấn luyện chạy hơn 7.5 phút vẫn chưa
  xong. Vì không ràng buộc, điểm dự đoán có thể vượt quá 5.
- Đổi người dùng hoặc phim cần xem bằng hằng số `FOCUS_USERS`, `FOCUS_MOVIE` đầu file.
