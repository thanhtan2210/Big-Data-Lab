# %% [markdown]
# # CO3137 - Lab 01: Kafka & Spark
# Đọc 3 topic ratings, movies, tags từ Kafka, làm sạch và trả lời 4 câu hỏi của đề.
# Chạy: python lab01.py  (địa chỉ broker lấy từ biến môi trường BOOTSTRAP)

# %%
import os

import pyspark
from confluent_kafka.admin import AdminClient
from pyspark.sql import DataFrame, SparkSession, functions as F

# Cấu hình
BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9192,localhost:9292")
TOPICS = ["ratings", "movies", "tags"]

SCHEMAS = {
    "ratings": {"userId": "INT", "movieId": "INT", "rating": "DOUBLE", "timestamp": "BIGINT"},
    "movies":  {"movieId": "INT", "title": "STRING", "genres": "STRING"},
    "tags":    {"userId": "INT", "movieId": "INT", "tag": "STRING", "timestamp": "BIGINT"},
}
KEYS = {
    "ratings": ["userId", "movieId"],
    "movies":  ["movieId"],
    "tags":    ["userId", "movieId", "tag", "timestamp"],
}

MIN_RATINGS_TOP_MOVIES = 30   # phim phải có hơn 30 lượt
MIN_MOVIES_PER_TAG = 5        # dùng ở câu 4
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
    """Làm tròn cột khi in."""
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
    """Đọc toàn bộ một topic."""
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load())


def show_raw_format(raw: DataFrame) -> None:
    """Cho thấy cột value là binary, phải ép sang chuỗi mới đọc được."""
    raw.printSchema()
    raw.select("value").show(2, truncate=False)
    raw.selectExpr("CAST(value AS STRING) AS value").show(2, truncate=False)


# %% [markdown]
# ## 3. Giải mã và làm sạch

# %%
def decode(raw: DataFrame, topic: str) -> DataFrame:
    """binary -> chuỗi JSON -> cột đúng kiểu (sai kiểu thì thành null)."""
    columns = SCHEMAS[topic]
    json_schema = ", ".join(f"`{name}` STRING" for name in columns)
    return (raw
            .select(F.from_json(F.col("value").cast("string"), json_schema).alias("d"))
            .select([F.expr(f"try_cast(trim(d.`{name}`) AS {sql_type})").alias(name)
                     for name, sql_type in columns.items()]))


def drop_invalid(df: DataFrame, topic: str) -> DataFrame:
    """Bỏ bản ghi thiếu khoá hoặc giá trị không hợp lệ."""
    valid = df.dropna(subset=KEYS[topic])
    if topic == "ratings":
        valid = valid.filter(F.col("rating").between(0.5, 5.0))
    if topic == "tags":
        valid = valid.filter(F.length(F.trim("tag")) > 0)
    return valid


def clean(raw: DataFrame, topic: str) -> DataFrame:
    """Giải mã, bỏ bản ghi lỗi và trùng, in số bản ghi."""
    decoded = decode(raw, topic)
    valid = drop_invalid(decoded, topic)
    deduped = valid.dropDuplicates(KEYS[topic]).cache()

    n_raw, n_valid, n_final = decoded.count(), valid.count(), deduped.count()
    print(f"{topic:8s} raw={n_raw:>7d} invalid={n_raw - n_valid:>6d} "
          f"duplicate={n_valid - n_final:>7d} final={n_final:>7d}")
    return deduped


# %% [markdown]
# ## 4. Top 5 phim có điểm trung bình cao nhất (hơn 30 lượt đánh giá)
# Bằng điểm thì ưu tiên phim nhiều lượt hơn, rồi movieId nhỏ hơn.

# %%
def movie_statistics(ratings: DataFrame) -> DataFrame:
    """Điểm trung bình và số lượt đánh giá của mỗi phim."""
    return (ratings.groupBy("movieId")
            .agg(F.avg("rating").alias("avg_rating"), F.count("*").alias("n_ratings"))
            .cache())


def top_movies(movie_stats: DataFrame, movies: DataFrame) -> DataFrame:
    ranking = [F.desc("avg_rating"), F.desc("n_ratings"), "movieId"]
    return (movie_stats.filter(F.col("n_ratings") > MIN_RATINGS_TOP_MOVIES)
            .orderBy(*ranking)
            .limit(TOP_N)
            .join(movies.select("movieId", "title"), "movieId", "left")
            .orderBy(*ranking)   # join làm mất thứ tự
            .select("movieId", "title", rounded("avg_rating"), "n_ratings"))


# %% [markdown]
# ## 5. 5 tag gắn với điểm trung bình thấp nhất
# Điểm của tag = trung bình rating của các phim mang tag đó.

# %%
def normalized_movie_tags(tags: DataFrame) -> DataFrame:
    """Cặp (movieId, tag) không trùng, tag viết thường."""
    return tags.select("movieId", F.lower(F.trim("tag")).alias("tag")).distinct()


def tag_statistics(movie_tags: DataFrame, ratings: DataFrame) -> DataFrame:
    """Điểm trung bình, số phim và số lượt đánh giá của mỗi tag."""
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

# %%
def analyse_worst_tags(worst_tags: DataFrame, movie_tags: DataFrame, movie_stats: DataFrame,
                       tag_stats: DataFrame, ratings: DataFrame, movies: DataFrame) -> None:
    """In số liệu để trả lời câu 4."""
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

    # Câu 1
    check_cluster()

    # Câu 2
    raw = {topic: read_topic(spark, topic).cache() for topic in TOPICS}
    show_raw_format(raw["ratings"])
    ratings, movies, tags = (clean(raw[topic], topic) for topic in TOPICS)
    ratings.show(3)

    # Câu 3
    movie_stats = movie_statistics(ratings)
    top_movies(movie_stats, movies).show(truncate=False)

    # Câu 4
    movie_tags = normalized_movie_tags(tags)
    tag_stats = tag_statistics(movie_tags, ratings)
    worst_tags = lowest_rated_tags(tag_stats)
    worst_tags.select("tag", rounded("avg_rating"), "n_movies", "n_ratings").show(truncate=False)

    analyse_worst_tags(worst_tags, movie_tags, movie_stats, tag_stats, ratings, movies)

    spark.stop()


if __name__ == "__main__":
    main()
