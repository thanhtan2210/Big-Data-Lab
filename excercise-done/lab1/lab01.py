# %% [markdown]
# # CO3137 - Lab 01: Kafka & Spark
# Đọc 3 topic `ratings`, `movies`, `tags` từ Kafka, làm sạch dữ liệu và trả lời 4 câu hỏi:
#
# 1. Kết nối cụm Kafka 3 broker.
# 2. Tìm và xử lý lỗi định dạng dữ liệu (cột `value` là mảng byte).
# 3. Top 5 phim có điểm trung bình cao nhất (hơn 30 lượt đánh giá).
# 4. 5 tag gắn với điểm trung bình thấp nhất, và kết quả đó có đáng tin không.
#
# Cách chạy (địa chỉ broker lấy từ biến môi trường `BOOTSTRAP`):
#
#     BOOTSTRAP=10.1.1.10:30090,10.1.1.27:30091,10.1.1.203:30092 python lab01.py   # cụm của lớp
#     python lab01.py                                                              # cụm local

# %%
import os

import pyspark
from confluent_kafka.admin import AdminClient
from pyspark.sql import DataFrame, SparkSession, functions as F

# ---------------------------------------------------------------- cấu hình
BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9192,localhost:9292")
TOPICS = ["ratings", "movies", "tags"]

# Schema đích của từng topic: tên cột -> kiểu Spark SQL.
SCHEMAS = {
    "ratings": {"userId": "INT", "movieId": "INT", "rating": "DOUBLE", "timestamp": "BIGINT"},
    "movies":  {"movieId": "INT", "title": "STRING", "genres": "STRING"},
    "tags":    {"userId": "INT", "movieId": "INT", "tag": "STRING", "timestamp": "BIGINT"},
}
# Khoá tự nhiên dùng để loại bản ghi thiếu khoá và bản ghi trùng.
KEYS = {
    "ratings": ["userId", "movieId"],
    "movies":  ["movieId"],
    "tags":    ["userId", "movieId", "tag", "timestamp"],
}

MIN_RATINGS_TOP_MOVIES = 30   # đề: phim phải có HƠN 30 lượt đánh giá
MIN_MOVIES_PER_TAG = 5        # ngưỡng dùng để kiểm chứng câu 4
TOP_N = 5


def create_spark() -> SparkSession:
    spark = (SparkSession.builder
             .appName("CO3137-Lab01")
             .master("local[*]")
             .config("spark.jars.packages",
                     f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
             .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    print("Spark", spark.version)
    return spark


def rounded(col: str, digits: int = 3):
    """Làm tròn một cột khi hiển thị, giữ nguyên tên cột."""
    return F.round(col, digits).alias(col)


# %% [markdown]
# ## 1. Kết nối 3 broker

# %%
def check_cluster() -> None:
    """In danh sách broker và số partition của mỗi topic."""
    metadata = AdminClient({"bootstrap.servers": BOOTSTRAP}).list_topics(timeout=10)
    brokers = sorted(f"{b.id}@{b.host}:{b.port}" for b in metadata.brokers.values())
    print("Brokers:", brokers)
    for topic in TOPICS:
        print(f"topic {topic}: {len(metadata.topics[topic].partitions)} partitions")


# %% [markdown]
# ## 2. Đọc dữ liệu thô và tìm lỗi định dạng

# %%
def read_topic(spark: SparkSession, topic: str) -> DataFrame:
    """Đọc toàn bộ một topic dưới dạng batch. Kết quả có schema cố định của Kafka."""
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load())


def show_raw_format(raw: DataFrame) -> None:
    """Minh hoạ lỗi định dạng: `value` là binary, phải ép sang chuỗi mới đọc được."""
    raw.printSchema()
    raw.select("value").show(2, truncate=False)
    raw.selectExpr("CAST(value AS STRING) AS value").show(2, truncate=False)


# %% [markdown]
# ## 3. Giải mã và làm sạch
# Cột `value` là mảng byte. Ép sang chuỗi, đọc JSON với mọi trường kiểu chuỗi
# (để không mất dữ liệu nếu producer ghi số dưới dạng chuỗi), rồi ép kiểu bằng
# `try_cast`: giá trị sai kiểu thành `null` thay vì làm hỏng cả job.

# %%
def decode(raw: DataFrame, topic: str) -> DataFrame:
    """binary -> chuỗi JSON -> struct toàn STRING -> từng cột đúng kiểu."""
    columns = SCHEMAS[topic]
    json_schema = ", ".join(f"`{name}` STRING" for name in columns)
    return (raw
            .select(F.from_json(F.col("value").cast("string"), json_schema).alias("d"))
            .select([F.expr(f"try_cast(trim(d.`{name}`) AS {sql_type})").alias(name)
                     for name, sql_type in columns.items()]))


def drop_invalid(df: DataFrame, topic: str) -> DataFrame:
    """Loại bản ghi thiếu khoá hoặc có giá trị nằm ngoài miền hợp lệ."""
    valid = df.dropna(subset=KEYS[topic])
    if topic == "ratings":
        valid = valid.filter(F.col("rating").between(0.5, 5.0))
    if topic == "tags":
        valid = valid.filter(F.length(F.trim("tag")) > 0)
    return valid


def clean(raw: DataFrame, topic: str) -> DataFrame:
    """Giải mã, loại bản ghi lỗi và bản ghi trùng; in số bản ghi sau từng bước."""
    decoded = decode(raw, topic)
    valid = drop_invalid(decoded, topic)
    deduped = valid.dropDuplicates(KEYS[topic]).cache()

    n_raw, n_valid, n_final = decoded.count(), valid.count(), deduped.count()
    print(f"{topic:8s} raw={n_raw:>7d} invalid={n_raw - n_valid:>6d} "
          f"duplicate={n_valid - n_final:>7d} final={n_final:>7d}")
    return deduped


# %% [markdown]
# ## 4. Top 5 phim có điểm trung bình cao nhất (hơn 30 lượt đánh giá)
# Sắp theo điểm chưa làm tròn; khi bằng điểm thì ưu tiên phim nhiều lượt đánh giá hơn,
# rồi đến movieId nhỏ hơn, để kết quả ổn định giữa các lần chạy.

# %%
def movie_statistics(ratings: DataFrame) -> DataFrame:
    """Điểm trung bình và số lượt đánh giá của từng phim."""
    return (ratings.groupBy("movieId")
            .agg(F.avg("rating").alias("avg_rating"), F.count("*").alias("n_ratings"))
            .cache())


def top_movies(movie_stats: DataFrame, movies: DataFrame) -> DataFrame:
    ranking = [F.desc("avg_rating"), F.desc("n_ratings"), "movieId"]
    return (movie_stats.filter(F.col("n_ratings") > MIN_RATINGS_TOP_MOVIES)
            .orderBy(*ranking)
            .limit(TOP_N)
            .join(movies.select("movieId", "title"), "movieId", "left")
            .orderBy(*ranking)
            .select("movieId", "title", rounded("avg_rating"), "n_ratings"))


# %% [markdown]
# ## 5. 5 tag gắn với điểm trung bình thấp nhất
# Điểm của một tag là trung bình mọi lượt đánh giá của các phim mang tag đó.
# Tag được chuẩn hoá (chữ thường, bỏ khoảng trắng), mỗi cặp (phim, tag) chỉ tính một lần
# để một phim được nhiều người gắn cùng tag không bị đếm lặp.

# %%
def normalized_movie_tags(tags: DataFrame) -> DataFrame:
    return tags.select("movieId", F.lower(F.trim("tag")).alias("tag")).distinct()


def tag_statistics(movie_tags: DataFrame, ratings: DataFrame) -> DataFrame:
    """Với mỗi tag: điểm trung bình, số phim mang tag và tổng số lượt đánh giá."""
    return (movie_tags.join(ratings, "movieId")
            .groupBy("tag")
            .agg(F.avg("rating").alias("avg_rating"),
                 F.countDistinct("movieId").alias("n_movies"),
                 F.count("*").alias("n_ratings"))
            .cache())


def lowest_rated_tags(tag_stats: DataFrame, min_movies: int = 1) -> DataFrame:
    return (tag_stats.filter(F.col("n_movies") >= min_movies)
            .orderBy("avg_rating", F.desc("n_ratings"), "tag")
            .limit(TOP_N))


# %% [markdown]
# ## 6. Phim mang các tag này có thật sự bị chấm thấp?
# Xem từng phim mang 5 tag trên, so với điểm trung bình toàn bộ, và tính lại khi
# đặt ngưỡng số phim tối thiểu cho mỗi tag.

# %%
def analyse_worst_tags(worst_tags: DataFrame, movie_tags: DataFrame, movie_stats: DataFrame,
                       tag_stats: DataFrame, ratings: DataFrame, movies: DataFrame) -> None:
    tag_names = [row["tag"] for row in worst_tags.collect()]

    detail = (movie_tags.filter(F.col("tag").isin(tag_names))
              .join(movie_stats, "movieId")
              .join(movies.select("movieId", "title"), "movieId", "left")
              .select("tag", "movieId", "title", rounded("avg_rating"), "n_ratings")
              .orderBy("tag", "avg_rating"))
    detail.show(50, truncate=False)

    print("Số phim mang mỗi tag:")
    (detail.groupBy("tag")
           .agg(F.count("*").alias("n_movies"), F.sum("n_ratings").alias("total_ratings"))
           .orderBy("tag")
           .show())

    print("Điểm trung bình toàn bộ dữ liệu:")
    ratings.agg(F.round(F.avg("rating"), 3).alias("global_avg"),
                F.count("*").alias("n_ratings")).show()

    print("Phân bố số phim của mỗi tag:")
    tag_stats.groupBy("n_movies").count().orderBy("n_movies").show(10)

    print(f"Kiểm chứng: 5 tag thấp nhất khi tag phải gắn với ít nhất {MIN_MOVIES_PER_TAG} phim")
    (lowest_rated_tags(tag_stats, MIN_MOVIES_PER_TAG)
        .select("tag", rounded("avg_rating"), "n_movies", "n_ratings")
        .show(truncate=False))


# %%
def main() -> None:
    spark = create_spark()

    check_cluster()

    raw = {topic: read_topic(spark, topic).cache() for topic in TOPICS}
    show_raw_format(raw["ratings"])

    ratings, movies, tags = (clean(raw[topic], topic) for topic in TOPICS)
    ratings.show(3)

    movie_stats = movie_statistics(ratings)
    top_movies(movie_stats, movies).show(truncate=False)

    movie_tags = normalized_movie_tags(tags)
    tag_stats = tag_statistics(movie_tags, ratings)
    worst_tags = lowest_rated_tags(tag_stats)
    worst_tags.select("tag", rounded("avg_rating"), "n_movies", "n_ratings").show(truncate=False)

    analyse_worst_tags(worst_tags, movie_tags, movie_stats, tag_stats, ratings, movies)

    spark.stop()


if __name__ == "__main__":
    main()
