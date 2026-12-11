# %% [markdown]
# # CO3137 - Lab 03: GraphFrames
# Đồ thị hai phía user -> movie, mỗi cạnh là một lượt đánh giá (thuộc tính `rating`).
#
# 0. Đọc 3 topic `Lab1_*` từ Kafka và xây GraphFrame.
# 1. In-degree / weighted in-degree: kiểm tra popularity bias.
# 2. PageRank toàn cục: top-20 phim.
# 3. (bonus) Motif: phim gây tranh cãi nhất (nhiều cặp user chấm lệch nhau >= 3 điểm).
#
#     python lab03.py
#
# Địa chỉ broker lấy từ biến môi trường `BOOTSTRAP` (giống Lab 1).

# %%
import os

import pyspark
from graphframes import GraphFrame
from pyspark.sql import DataFrame, SparkSession, functions as F

# ---------------------------------------------------------------- cấu hình
BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9192,localhost:9292")
TOPIC_PREFIX = "Lab1_"
TOP_N = 20
QUALITY_MIN_RATINGS = 30      # chỉ so điểm của phim có đủ lượt đánh giá
PAGERANK_RESET = 0.15
PAGERANK_ITERATIONS = 10
POLARIZED_GAP = 3.0           # hai điểm chênh nhau ít nhất 3.0 là một cặp phân cực
TOP_POLARIZED = 10

SCHEMAS = {
    "ratings": {"userId": "INT", "movieId": "INT", "rating": "DOUBLE", "timestamp": "BIGINT"},
    "movies":  {"movieId": "INT", "title": "STRING", "genres": "STRING"},
    "tags":    {"userId": "INT", "movieId": "INT", "tag": "STRING", "timestamp": "BIGINT"},
}
KEYS = {"ratings": ["userId", "movieId"], "movies": ["movieId"],
        "tags": ["userId", "movieId", "tag", "timestamp"]}


def create_spark() -> SparkSession:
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
    return spark


def rounded(col: str, digits: int = 3):
    return F.round(col, digits).alias(col)


def movie_ids(df: DataFrame) -> DataFrame:
    return df.select("movieId")


def overlap(a: DataFrame, b: DataFrame) -> int:
    """Số phim có mặt trong cả hai danh sách."""
    return movie_ids(a).intersect(movie_ids(b)).count()


# %% [markdown]
# ## Exercise 0: đọc 3 topic và xây đồ thị

# %%
def load(spark: SparkSession, name: str) -> DataFrame:
    """Đọc một topic, giải mã JSON theo schema, bỏ bản ghi thiếu khoá hoặc trùng."""
    columns = SCHEMAS[name]
    json_schema = ", ".join(f"`{c}` STRING" for c in columns)
    raw = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", TOPIC_PREFIX + name)
           .option("startingOffsets", "earliest")
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), json_schema).alias("d"))
               .select([F.expr(f"try_cast(trim(d.`{c}`) AS {t})").alias(c)
                        for c, t in columns.items()])
               .dropna(subset=KEYS[name])
               .dropDuplicates(KEYS[name])
               .cache())


def build_graph(ratings: DataFrame, movies: DataFrame) -> tuple[GraphFrame, DataFrame]:
    """Đỉnh user có id `u<userId>`, đỉnh movie có id `m<movieId>` để hai loại không trùng id.

    Trả về đồ thị và bảng đỉnh movie (dùng lại để lấy tên phim)."""
    user_vertices = (ratings.select("userId").distinct()
                     .select(F.concat(F.lit("u"), "userId").alias("id"),
                             F.lit("user").alias("type")))
    movie_vertices = movies.select(F.concat(F.lit("m"), "movieId").alias("id"),
                                   F.lit("movie").alias("type"), "movieId", "title", "genres")
    vertices = user_vertices.unionByName(movie_vertices, allowMissingColumns=True).cache()

    edges = ratings.select(F.concat(F.lit("u"), "userId").alias("src"),
                           F.concat(F.lit("m"), "movieId").alias("dst"),
                           "rating").cache()

    graph = GraphFrame(vertices, edges)
    print("Đỉnh:", graph.vertices.count(), "(user:", user_vertices.count(),
          ", movie:", movie_vertices.count(), ")")
    print("Cạnh:", graph.edges.count())
    return graph, movie_vertices


# %% [markdown]
# ## Exercise 1: popularity bias
# In-degree của một phim = số user đã đánh giá (mỗi user đánh giá một phim tối đa một lần,
# nên bằng số người đánh giá khác nhau). Weighted in-degree = tổng điểm các lượt đánh giá.

# %%
def movie_degrees(graph: GraphFrame, movie_vertices: DataFrame) -> DataFrame:
    """inDegree, weighted_in_degree và avg_rating của mọi phim có đánh giá."""
    weighted = graph.edges.groupBy("dst").agg(F.sum("rating").alias("weighted_in_degree"),
                                              F.countDistinct("src").alias("distinct_raters"))
    stats = (graph.inDegrees.withColumnRenamed("id", "dst")
             .join(weighted, "dst")
             .join(movie_vertices.withColumnRenamed("id", "dst"), "dst")
             .withColumn("avg_rating", F.col("weighted_in_degree") / F.col("inDegree"))
             .cache())
    assert stats.filter("inDegree != distinct_raters").count() == 0, \
        "một user đánh giá cùng một phim nhiều lần"
    return stats


def ex1_popularity_bias(stats: DataFrame, ratings: DataFrame, n_edges: int) -> DataFrame:
    columns = ["movieId", "title", "inDegree",
               F.round("weighted_in_degree", 1).alias("weighted_in_degree"), rounded("avg_rating")]
    top_in = stats.orderBy(F.desc("inDegree"), F.desc("weighted_in_degree"), "movieId").limit(TOP_N)
    top_weighted = (stats.orderBy(F.desc("weighted_in_degree"), F.desc("inDegree"), "movieId")
                    .limit(TOP_N))

    print("Top-20 phim theo in-degree:")
    top_in.select(columns).show(TOP_N, truncate=45)
    print("Top-20 phim theo weighted in-degree:")
    top_weighted.select(columns).show(TOP_N, truncate=45)

    # Số liệu cho phần nhận xét.
    top_quality = (stats.filter(F.col("inDegree") > QUALITY_MIN_RATINGS)
                   .orderBy(F.desc("avg_rating"), F.desc("inDegree"), "movieId").limit(TOP_N))
    global_avg = ratings.agg(F.avg("rating")).first()[0]
    top_in_avg = top_in.agg(F.avg("avg_rating")).first()[0]
    share_top = top_in.agg(F.sum("inDegree")).first()[0] / n_edges

    print(f"Số phim chung giữa hai danh sách top-20: {overlap(top_in, top_weighted)}/20")
    print(f"Điểm TB toàn bộ: {global_avg:.3f} | điểm TB của top-20 in-degree: {top_in_avg:.3f}")
    print(f"Tương quan Pearson in-degree ~ weighted in-degree: "
          f"{stats.stat.corr('inDegree', 'weighted_in_degree'):.3f}")
    print(f"Tương quan Pearson in-degree ~ avg_rating (mọi phim): "
          f"{stats.stat.corr('inDegree', 'avg_rating'):.3f}")
    print(f"Top-20 in-degree trùng với top-20 điểm cao nhất (>30 lượt): "
          f"{overlap(top_in, top_quality)}/20")
    print(f"Top-20 in-degree chiếm {share_top:.1%} tổng số lượt đánh giá "
          f"trên {stats.count()} phim có đánh giá")
    return top_in


# %% [markdown]
# ## Exercise 2: PageRank toàn cục

# %%
def ex2_pagerank(graph: GraphFrame, stats: DataFrame, top_in: DataFrame) -> None:
    ranks = graph.pageRank(resetProbability=PAGERANK_RESET, maxIter=PAGERANK_ITERATIONS)
    top_pr = (ranks.vertices.filter("type = 'movie'")
              .join(stats.select(F.col("dst").alias("id"), "inDegree"), "id")
              .orderBy(F.desc("pagerank"), "movieId")
              .limit(TOP_N))
    print("Top-20 phim theo PageRank:")
    (top_pr.select("movieId", "title", "genres", F.round("pagerank", 4).alias("pagerank"),
                   "inDegree")
           .show(TOP_N, truncate=40))
    print(f"Top-20 PageRank trùng với top-20 in-degree: {overlap(top_pr, top_in)}/20")


# %% [markdown]
# ## Exercise 3 (bonus): motif tìm phim gây tranh cãi
# Motif hai user cùng trỏ tới một phim: (a)-[e1]->(m); (b)-[e2]->(m). Giữ a < b để mỗi cặp
# chỉ đếm một lần, và |e1.rating - e2.rating| >= 3 là một cặp phân cực.
# polarized_ratio = số cặp phân cực / tổng số cặp người đánh giá C(n, 2).

# %%
def polarized_pairs(graph: GraphFrame) -> DataFrame:
    return (graph.find("(a)-[e1]->(m); (b)-[e2]->(m)")
            .filter("a.id < b.id")
            .filter(F.abs(F.col("e1.rating") - F.col("e2.rating")) >= POLARIZED_GAP)
            .groupBy(F.col("m.movieId").alias("movieId"))
            .agg(F.count("*").alias("polarized_pairs")))


def with_ratio(polarized: DataFrame, stats: DataFrame) -> DataFrame:
    all_pairs = F.col("inDegree") * (F.col("inDegree") - 1) / 2
    return (polarized
            .join(stats.select("movieId", "title", "inDegree", "avg_rating"), "movieId")
            .withColumn("polarized_ratio", F.col("polarized_pairs") / all_pairs))


def ex3_controversial(graph: GraphFrame, stats: DataFrame, top_in: DataFrame) -> None:
    columns = ["movieId", "title", "polarized_pairs", "inDegree",
               rounded("avg_rating"), rounded("polarized_ratio")]
    polarized = with_ratio(polarized_pairs(graph), stats).cache()

    top_by_count = (polarized.orderBy(F.desc("polarized_pairs"), "movieId")
                    .limit(TOP_POLARIZED).cache())
    print("Top-10 phim gây tranh cãi nhất:")
    top_by_count.select(columns).show(truncate=45)
    print(f"Top-10 tranh cãi nằm trong top-20 in-degree: {overlap(top_by_count, top_in)}/10")

    print("Tỉ lệ cặp phân cực cao nhất trong số phim có ít nhất 30 lượt đánh giá:")
    (polarized.filter(F.col("inDegree") >= QUALITY_MIN_RATINGS)
              .orderBy(F.desc("polarized_ratio"))
              .select(columns)
              .show(5, truncate=45))


# %%
def main() -> None:
    spark = create_spark()

    ratings = load(spark, "ratings").filter(F.col("rating").between(0.5, 5.0))
    movies = load(spark, "movies")
    tags = load(spark, "tags")
    print("ratings:", ratings.count(), "| movies:", movies.count(), "| tags:", tags.count())

    graph, movie_vertices = build_graph(ratings, movies)
    stats = movie_degrees(graph, movie_vertices)

    top_in = ex1_popularity_bias(stats, ratings, graph.edges.count())
    ex2_pagerank(graph, stats, top_in)
    ex3_controversial(graph, stats, top_in)

    spark.stop()


if __name__ == "__main__":
    main()
