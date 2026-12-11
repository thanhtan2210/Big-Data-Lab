# Lab 3 – Phân tích đồ thị với GraphFrames

Biểu diễn MovieLens thành **đồ thị hai phía**: đỉnh user và đỉnh phim, mỗi lượt đánh giá là
một cạnh có hướng `user → movie` mang thuộc tính `rating`.

```
 u1 ──4.0──► m1          user 1 chấm Toy Story (movieId 1) 4.0 điểm
 u1 ──────► m…           mỗi lượt đánh giá khác của user 1 là một cạnh nữa
 u… ──────► m1           mỗi người khác đã chấm Toy Story là một cạnh đi vào m1
                         id đỉnh có tiền tố "u"/"m" để user 1 và phim 1 không trùng id
```

| Bài | Câu hỏi | Phép toán đồ thị |
|-----|---------|------------------|
| Ex 0 | Dựng đồ thị | `GraphFrame(vertices, edges)` |
| Ex 1 | Có popularity bias không? | `inDegrees`, tổng `rating` của cạnh vào (weighted in-degree) |
| Ex 2 | Phim nào quan trọng nhất? | `pageRank(resetProbability=0.15, maxIter=10)` |
| Ex 3 (bonus) | Phim nào gây tranh cãi? | motif `(a)-[e1]->(m); (b)-[e2]->(m)` với \|e1.rating − e2.rating\| ≥ 3 |

## Các hàm chính trong `lab03.py`

| Hàm | Việc làm |
|-----|----------|
| `load` | Đọc một topic `Lab1_*`, giải mã JSON, bỏ bản ghi lỗi/trùng. |
| `build_graph` | Tạo bảng đỉnh và bảng cạnh, trả về đồ thị và bảng đỉnh phim. |
| `movie_degrees` | In-degree, weighted in-degree, điểm trung bình của mọi phim (dùng chung cho 3 bài). |
| `ex1_popularity_bias` | Top-20 theo hai độ đo, tương quan, độ trùng với danh sách điểm cao. |
| `ex2_pagerank` | Top-20 phim theo PageRank, so với top-20 in-degree. |
| `polarized_pairs` / `with_ratio` | Đếm cặp phân cực mỗi phim; chia cho C(n, 2) để ra tỉ lệ. |
| `ex3_controversial` | Top-10 theo số cặp phân cực và top theo tỉ lệ để đối chiếu. |

## Cách chạy

```bash
# trong thư mục lab3, cụm Kafka của Lab 1 phải đang chạy và đã có topic Lab1_*
docker compose run --rm spark python3 -u lab03.py > lab03_output.txt
```

GraphFrames được tải tự động qua `spark.jars.packages`
(`io.graphframes:graphframes-spark4_2.13:0.9.3`).

## Kết quả chính

- Có popularity bias: chỉ 6/20 phim phổ biến nhất nằm trong top-20 điểm cao;
  weighted in-degree gần như trùng in-degree (tương quan 0.993).
- PageRank trùng 16/20 phim với top in-degree.
- Số cặp phân cực tăng theo bình phương số người xem, nên đếm thô chủ yếu đo độ phổ biến;
  tỉ lệ cặp phân cực mới chỉ ra phim gây chia rẽ thật (*The Thin Red Line* 20.2%).
