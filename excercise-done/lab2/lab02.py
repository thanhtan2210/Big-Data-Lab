# %% [markdown]
# # CO3137 - Lab 02: Spark Structured Streaming
# Đọc các topic Lab1_* dạng stream và làm 4 bài tập. Mỗi bài chạy RUN_SECONDS giây rồi dừng.
# Chạy: python lab02.py ex1|ex2|ex3|ex4|all

# %%
import os
import sys
import time
from dataclasses import dataclass

import pyspark
from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.streaming import StreamingQuery

# Cấu hình
BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9192,localhost:9292")
RUN_SECONDS = int(os.environ.get("RUN_SECONDS", "30"))
TOPIC_PREFIX = "Lab1_"
TRIGGER = "5 seconds"
ROWS_PER_TRIGGER = 100
WATERMARK = "10 minutes"
WINDOW = "5 minutes"
TOP_PER_WINDOW = 3

SCHEMAS = {
    "ratings": {"userId": "INT", "movieId": "INT", "rating": "DOUBLE", "timestamp": "BIGINT"},
    "movies":  {"movieId": "INT", "title": "STRING", "genres": "STRING"},
    "tags":    {"userId": "INT", "movieId": "INT", "tag": "STRING", "timestamp": "BIGINT"},
}
TEXT_COLUMNS = {"title", "genres", "tag"}   # được phép null


def create_spark() -> SparkSession:
    spark = (SparkSession.builder
             .appName("CO3137-Lab02")
             .master("local[*]")
             .config("spark.jars.packages",
                     f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
             .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# %% [markdown]
# ## Exercise 1: đọc 3 topic và ép kiểu theo schema

# %%
@dataclass
class Sources:
    movies: DataFrame    # bảng tĩnh
    ratings: DataFrame   # stream
    tags: DataFrame      # stream


def decode(raw: DataFrame, name: str) -> DataFrame:
    """binary -> chuỗi JSON -> cột đúng kiểu, bỏ dòng thiếu khoá."""
    columns = SCHEMAS[name]
    json_schema = ", ".join(f"`{c}` STRING" for c in columns)
    keys = [c for c in columns if c not in TEXT_COLUMNS]
    return (raw.select(F.from_json(F.col("value").cast("string"), json_schema).alias("d"))
               .select([F.expr(f"try_cast(trim(d.`{c}`) AS {t})").alias(c)
                        for c, t in columns.items()])
               .dropna(subset=keys))


def kafka_reader(reader, name: str):
    """Cấu hình chung cho spark.read và spark.readStream."""
    return (reader.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", TOPIC_PREFIX + name)
            .option("startingOffsets", "earliest"))


def read_stream(spark: SparkSession, name: str) -> DataFrame:
    """Stream một topic, mỗi trigger tối đa ROWS_PER_TRIGGER bản ghi."""
    raw = (kafka_reader(spark.readStream, name)
           .option("maxOffsetsPerTrigger", ROWS_PER_TRIGGER)
           .load())
    return decode(raw, name)


def load_sources(spark: SparkSession) -> Sources:
    """Tạo 3 nguồn dữ liệu dùng chung cho 4 bài."""
    movies = decode(kafka_reader(spark.read, "movies").load(), "movies").cache()
    ratings = (read_stream(spark, "ratings")
               .withColumn("eventTime", F.timestamp_seconds("timestamp"))
               .filter(F.col("rating").between(0.5, 5.0)))
    tags = (read_stream(spark, "tags")
            .withColumn("tagTime", F.timestamp_seconds("timestamp"))
            .withColumn("tag", F.lower(F.trim("tag")))
            .filter(F.length("tag") > 0))
    return Sources(movies, ratings, tags)


def run_for_a_while(query: StreamingQuery, seconds: int = RUN_SECONDS) -> None:
    """Chạy query một lúc rồi dừng, in watermark của batch cuối."""
    try:
        query.awaitTermination(seconds)
    finally:
        progress = query.lastProgress
        query.stop()
    if progress:
        dropped = sum(op.get("numRowsDroppedByWatermark", 0)
                      for op in progress.get("stateOperators", []))
        print(f"[{query.name}] batch cuối={progress['batchId']} "
              f"watermark={progress.get('eventTime', {}).get('watermark')} "
              f"dòng bị watermark loại (batch cuối)={dropped}")


def console_query(df: DataFrame, name: str, mode: str) -> StreamingQuery:
    return (df.writeStream.queryName(name)
            .outputMode(mode)
            .trigger(processingTime=TRIGGER)
            .format("console").option("truncate", "false").option("numRows", 10)
            .start())


def ex1(src: Sources) -> None:
    print("movies:", src.movies.count(), "phim")
    for df in (src.movies, src.ratings, src.tags):
        df.printSchema()

    def describe_batch(name: str, time_col: str):
        """Hàm cho foreachBatch: in số dòng và khoảng thời gian của batch."""
        def describe(df: DataFrame, batch_id: int) -> None:
            row = df.agg(F.count("*").alias("n"), F.min(time_col).alias("min_t"),
                         F.max(time_col).alias("max_t")).first()
            print(f"[{name}] batch {batch_id}: {row['n']} dòng, {time_col} từ {row['min_t']} "
                  f"đến {row['max_t']}")
            if batch_id == 0:
                df.show(3, truncate=False)
        return describe

    queries = [
        src.ratings.writeStream.queryName("ex1_ratings").trigger(processingTime=TRIGGER)
           .foreachBatch(describe_batch("ratings", "eventTime")).start(),
        src.tags.writeStream.queryName("ex1_tags").trigger(processingTime=TRIGGER)
           .foreachBatch(describe_batch("tags", "tagTime")).start(),
    ]
    time.sleep(RUN_SECONDS)
    for query in queries:
        query.stop()


# %% [markdown]
# ## Exercise 2: thể loại nào đang hot?

# %%
def ex2(src: Sources) -> None:
    hot_genres = (src.ratings.join(src.movies, "movieId")
                  .withColumn("genre", F.explode(F.split("genres", r"\|")))
                  .groupBy("genre")
                  .agg(F.count("*").alias("n_ratings"),
                       F.round(F.avg("rating"), 3).alias("avg_rating"))
                  .orderBy(F.desc("n_ratings"), "genre"))
    run_for_a_while(console_query(hot_genres, "ex2_hot_genres", "complete"))


# %% [markdown]
# ## Exercise 3: Trending Now
# dense_rank không dùng được trên stream, nên xếp hạng trong foreachBatch.

# %%
def ex3(src: Sources) -> None:
    counts = (src.ratings.withWatermark("eventTime", WATERMARK)   # trước khi gom nhóm
              .groupBy(F.window("eventTime", WINDOW), "movieId")
              .agg(F.count("*").alias("cnt")))

    titles = src.movies.select("movieId", "title")
    rank_in_window = Window.partitionBy("window").orderBy(F.desc("cnt"), F.asc("movieId"))

    def show_top_per_window(df: DataFrame, batch_id: int) -> None:
        ranked = (df.withColumn("rank", F.dense_rank().over(rank_in_window))
                    .filter(F.col("rank") <= TOP_PER_WINDOW)
                    .join(titles, "movieId", "left")
                    .select("window", "movieId", "title", "cnt", "rank"))
        n_windows = ranked.select("window").distinct().count()
        max_rows = ranked.groupBy("window").count().agg(F.max("count")).first()[0]
        print(f"-------- Batch {batch_id}: {n_windows} cửa sổ, "
              f"tối đa {max_rows} dòng/cửa sổ --------")
        # Cửa sổ mới nhất ở trên cùng.
        ranked.orderBy(F.desc("window.start"), "rank").show(12, truncate=False)

    query = (counts.writeStream.queryName("ex3_trending")
             .outputMode("complete")
             .trigger(processingTime=TRIGGER)
             .foreachBatch(show_top_per_window)
             .start())
    run_for_a_while(query)
    print("Kế hoạch thực thi (EventTimeWatermark nằm trước bước gom theo cửa sổ):")
    counts.explain()


# %% [markdown]
# ## Exercise 4: Stream-stream join tags và ratings

# %%
def ex4(src: Sources) -> None:
    rated = (src.ratings.withWatermark("eventTime", WATERMARK)
             .select("movieId", "userId", "rating", F.col("eventTime").alias("ratingTime")))
    tagged = (src.tags.withWatermark("tagTime", WATERMARK)
              .select(F.col("movieId").alias("tagMovieId"), "tag", "tagTime"))

    pairs = (rated.join(tagged, rated.movieId == tagged.tagMovieId, "inner")
             .select("movieId", "tag", "rating", "ratingTime", "tagTime"))

    run_for_a_while(console_query(pairs, "ex4_rating_tag", "append"))
    print("Kế hoạch thực thi (EventTimeWatermark trên cả hai nhánh của phép join):")
    pairs.explain()


# %%
EXERCISES = {"ex1": ex1, "ex2": ex2, "ex3": ex3, "ex4": ex4}


def main(targets: list[str]) -> None:
    """Chạy lần lượt các bài được chọn."""
    selected = list(EXERCISES) if "all" in targets else [t for t in EXERCISES if t in targets]
    spark = create_spark()
    sources = load_sources(spark)
    for name in selected:
        print(f"\n==================== {name} ====================")
        EXERCISES[name](sources)
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:] or ["all"])
