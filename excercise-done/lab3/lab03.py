# %% [markdown]
# # CO3137 - Lab 03: GraphFrames
# Đồ thị hai phía user -> movie, mỗi cạnh là một lượt đánh giá (trọng số = rating).
#
#     python lab03.py
#
# Địa chỉ broker lấy từ biến môi trường `BOOTSTRAP` (giống Lab 1).

# %%
import os

import pyspark
from graphframes import GraphFrame
from pyspark.sql import SparkSession, functions as F

BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9192,localhost:9292")

spark = (SparkSession.builder
    .appName("CO3137-Lab03")
    .master("local[*]")
    .config("spark.jars.packages",
            f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__},"
            "io.graphframes:graphframes-spark4_2.13:0.9.3")
    .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.sparkContext.setCheckpointDir("/tmp/graphframes-checkpoint")

# %% [markdown]
# ## Exercise 0: đọc 3 topic và ép kiểu theo schema

# %%
SCHEMAS = {
    "ratings": {"userId": "INT", "movieId": "INT", "rating": "DOUBLE", "timestamp": "BIGINT"},
    "movies":  {"movieId": "INT", "title": "STRING", "genres": "STRING"},
    "tags":    {"userId": "INT", "movieId": "INT", "tag": "STRING", "timestamp": "BIGINT"},
}
KEYS = {"ratings": ["userId", "movieId"], "movies": ["movieId"],
        "tags": ["userId", "movieId", "tag", "timestamp"]}

def load(name):
    cols = SCHEMAS[name]
    json_schema = ", ".join(f"`{c}` STRING" for c in cols)
    raw = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", f"Lab1_{name}")
           .option("startingOffsets", "earliest")
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), json_schema).alias("d"))
               .select([F.expr(f"try_cast(trim(d.`{c}`) AS {t})").alias(c) for c, t in cols.items()])
               .dropna(subset=KEYS[name])
               .dropDuplicates(KEYS[name])
               .cache())

ratings = load("ratings").filter(F.col("rating").between(0.5, 5.0))
movies = load("movies")
tags = load("tags")
print("ratings:", ratings.count(), "| movies:", movies.count(), "| tags:", tags.count())

# %% [markdown]
# ## Xây đồ thị user -> movie
# Đỉnh user có id dạng `u<userId>`, đỉnh movie có id dạng `m<movieId>` để không trùng nhau.

# %%
user_vertices = (ratings.select("userId").distinct()
                 .select(F.concat(F.lit("u"), "userId").alias("id"), F.lit("user").alias("type")))
movie_vertices = movies.select(F.concat(F.lit("m"), "movieId").alias("id"), F.lit("movie").alias("type"),
                               "movieId", "title", "genres")
vertices = user_vertices.unionByName(movie_vertices, allowMissingColumns=True).cache()

edges = ratings.select(F.concat(F.lit("u"), "userId").alias("src"),
                       F.concat(F.lit("m"), "movieId").alias("dst"),
                       "rating").cache()

g = GraphFrame(vertices, edges)
print("Đỉnh:", g.vertices.count(), "(user:", user_vertices.count(), ", movie:", movie_vertices.count(), ")")
print("Cạnh:", g.edges.count())

# %% [markdown]
# ## Exercise 1: popularity bias
# In-degree của một phim = số user đã đánh giá (mỗi user đánh giá một phim tối đa một lần,
# nên bằng số người đánh giá khác nhau). Weighted in-degree = tổng điểm các lượt đánh giá.

# %%
weighted = g.edges.groupBy("dst").agg(F.sum("rating").alias("weighted_in_degree"),
                                      F.countDistinct("src").alias("distinct_raters"))
movie_stats = (g.inDegrees.withColumnRenamed("id", "dst")
               .join(weighted, "dst")
               .join(movie_vertices.withColumnRenamed("id", "dst"), "dst")
               .withColumn("avg_rating", F.col("weighted_in_degree") / F.col("inDegree"))
               .cache())

assert movie_stats.filter("inDegree != distinct_raters").count() == 0

cols = ["movieId", "title", "inDegree", F.round("weighted_in_degree", 1).alias("weighted_in_degree"),
        F.round("avg_rating", 3).alias("avg_rating")]
top_in = movie_stats.orderBy(F.desc("inDegree"), F.desc("weighted_in_degree"), "movieId").limit(20)
top_weighted = movie_stats.orderBy(F.desc("weighted_in_degree"), F.desc("inDegree"), "movieId").limit(20)

print("Top-20 phim theo in-degree:")
top_in.select(cols).show(20, truncate=45)
print("Top-20 phim theo weighted in-degree:")
top_weighted.select(cols).show(20, truncate=45)

# Số liệu cho phần nhận xét.
overlap = top_in.select("movieId").intersect(top_weighted.select("movieId")).count()
global_avg = ratings.agg(F.avg("rating")).first()[0]
top_in_avg = top_in.agg(F.avg("avg_rating")).first()[0]
corr_all = movie_stats.stat.corr("inDegree", "avg_rating")
corr_w = movie_stats.stat.corr("inDegree", "weighted_in_degree")
quality20 = (movie_stats.filter("inDegree > 30")
             .orderBy(F.desc("avg_rating"), F.desc("inDegree"), "movieId").limit(20))
quality_overlap = top_in.select("movieId").intersect(quality20.select("movieId")).count()
share_top20 = top_in.agg(F.sum("inDegree")).first()[0] / g.edges.count()
print(f"Số phim chung giữa hai danh sách top-20: {overlap}/20")
print(f"Điểm TB toàn bộ: {global_avg:.3f} | điểm TB của top-20 in-degree: {top_in_avg:.3f}")
print(f"Tương quan Pearson in-degree ~ weighted in-degree: {corr_w:.3f}")
print(f"Tương quan Pearson in-degree ~ avg_rating (mọi phim): {corr_all:.3f}")
print(f"Top-20 in-degree trùng với top-20 điểm cao nhất (>30 lượt): {quality_overlap}/20")
print(f"Top-20 in-degree chiếm {share_top20:.1%} tổng số lượt đánh giá "
      f"trên {movie_stats.count()} phim có đánh giá")

# %% [markdown]
# ## Exercise 2: PageRank toàn cục

# %%
pr = g.pageRank(resetProbability=0.15, maxIter=10)
top_pr = (pr.vertices.filter("type = 'movie'")
          .join(movie_stats.select(F.col("dst").alias("id"), "inDegree"), "id")
          .orderBy(F.desc("pagerank"), "movieId")
          .limit(20))
print("Top-20 phim theo PageRank:")
top_pr.select("movieId", "title", "genres", F.round("pagerank", 4).alias("pagerank"), "inDegree") \
      .show(20, truncate=40)

pr_overlap = top_pr.select("movieId").intersect(top_in.select("movieId")).count()
print(f"Top-20 PageRank trùng với top-20 in-degree: {pr_overlap}/20")

# %% [markdown]
# ## Exercise 3 (bonus): motif tìm phim gây tranh cãi
# Motif hai user cùng trỏ tới một phim: (a)-[e1]->(m); (b)-[e2]->(m). Giữ a < b để mỗi cặp
# chỉ đếm một lần, và |e1.rating - e2.rating| >= 3 là một cặp phân cực.

# %%
polarized = (g.find("(a)-[e1]->(m); (b)-[e2]->(m)")
             .filter("a.id < b.id")
             .filter(F.abs(F.col("e1.rating") - F.col("e2.rating")) >= 3.0)
             .groupBy(F.col("m.movieId").alias("movieId"))
             .agg(F.count("*").alias("polarized_pairs")))

top_polarized = (polarized
                 .join(movie_stats.select("movieId", "title", "inDegree", "avg_rating"), "movieId")
                 .withColumn("all_pairs", F.col("inDegree") * (F.col("inDegree") - 1) / 2)
                 .withColumn("polarized_ratio", F.col("polarized_pairs") / F.col("all_pairs"))
                 .orderBy(F.desc("polarized_pairs"), "movieId")
                 .limit(10)
                 .cache())
print("Top-10 phim gây tranh cãi nhất:")
top_polarized.select("movieId", "title", "polarized_pairs", "inDegree",
                     F.round("avg_rating", 3).alias("avg_rating"),
                     F.round("polarized_ratio", 3).alias("polarized_ratio")).show(truncate=45)

polar_in_top_in = top_polarized.select("movieId").intersect(top_in.select("movieId")).count()
print(f"Top-10 tranh cãi nằm trong top-20 in-degree: {polar_in_top_in}/10")
print("Tỉ lệ cặp phân cực cao nhất trong số phim có ít nhất 30 lượt đánh giá:")
(polarized.join(movie_stats.select("movieId", "title", "inDegree", "avg_rating"), "movieId")
          .filter("inDegree >= 30")
          .withColumn("polarized_ratio",
                      F.col("polarized_pairs") / (F.col("inDegree") * (F.col("inDegree") - 1) / 2))
          .orderBy(F.desc("polarized_ratio"))
          .select("movieId", "title", "polarized_pairs", "inDegree",
                  F.round("avg_rating", 3).alias("avg_rating"),
                  F.round("polarized_ratio", 3).alias("polarized_ratio"))
          .show(5, truncate=45))

# %%
spark.stop()
