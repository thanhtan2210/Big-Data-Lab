# %% [markdown]
# # CO3137 - Lab 02: Spark Structured Streaming
# Đọc 3 topic `Lab1_movies`, `Lab1_ratings`, `Lab1_tags` và trả lời 4 bài tập.
# Mỗi bài là một streaming query, chạy trong `RUN_SECONDS` giây rồi dừng:
#
#     python lab02.py ex1|ex2|ex3|ex4|all
#
# Địa chỉ broker lấy từ biến môi trường `BOOTSTRAP` (giống Lab 1).

# %%
import os
import sys
import time

import pyspark
from pyspark.sql import SparkSession, Window, functions as F

BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9192,localhost:9292")
RUN_SECONDS = int(os.environ.get("RUN_SECONDS", "30"))
TRIGGER = "5 seconds"
ROWS_PER_TRIGGER = 100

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

# %% [markdown]
# ## Exercise 1: đọc 3 topic và ép kiểu theo schema
# `value` là JSON dạng byte: ép sang chuỗi, đọc JSON với mọi trường kiểu chuỗi rồi
# `try_cast` về kiểu đúng, giống Lab 1. Ratings và tags đọc dạng stream, tối đa
# 100 bản ghi mỗi trigger; movies là bảng tĩnh đọc một lần.

# %%
SCHEMAS = {
    "ratings": {"userId": "INT", "movieId": "INT", "rating": "DOUBLE", "timestamp": "BIGINT"},
    "movies":  {"movieId": "INT", "title": "STRING", "genres": "STRING"},
    "tags":    {"userId": "INT", "movieId": "INT", "tag": "STRING", "timestamp": "BIGINT"},
}

def decode(raw, name):
    cols = SCHEMAS[name]
    json_schema = ", ".join(f"`{c}` STRING" for c in cols)
    return (raw.select(F.from_json(F.col("value").cast("string"), json_schema).alias("d"))
               .select([F.expr(f"try_cast(trim(d.`{c}`) AS {t})").alias(c) for c, t in cols.items()])
               .dropna(subset=[c for c in cols if c not in ("title", "genres", "tag")]))

def kafka_options(reader, topic):
    return (reader.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest"))

def read_stream(name):
    raw = (kafka_options(spark.readStream, f"Lab1_{name}")
           .option("maxOffsetsPerTrigger", ROWS_PER_TRIGGER)
           .load())
    return decode(raw, name)

movies = decode(kafka_options(spark.read, "Lab1_movies").load(), "movies").cache()
ratings = (read_stream("ratings")
           .withColumn("eventTime", F.timestamp_seconds("timestamp"))
           .filter(F.col("rating").between(0.5, 5.0)))
tags = (read_stream("tags")
        .withColumn("tagTime", F.timestamp_seconds("timestamp"))
        .withColumn("tag", F.lower(F.trim("tag")))
        .filter(F.length("tag") > 0))


def run(query, seconds=RUN_SECONDS):
    """Chạy query trong một khoảng thời gian rồi dừng, in số dòng bị watermark loại."""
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


def ex1():
    print("movies:", movies.count(), "phim")
    movies.printSchema()
    ratings.printSchema()
    tags.printSchema()

    def describe(name, time_col):
        def show_batch(df, batch_id):
            row = df.agg(F.count("*").alias("n"), F.min(time_col).alias("min_t"),
                         F.max(time_col).alias("max_t")).first()
            print(f"[{name}] batch {batch_id}: {row['n']} dòng, {time_col} từ {row['min_t']} "
                  f"đến {row['max_t']}")
            if batch_id == 0:
                df.show(3, truncate=False)
        return show_batch

    queries = [
        ratings.writeStream.queryName("ex1_ratings").trigger(processingTime=TRIGGER)
               .foreachBatch(describe("ratings", "eventTime")).start(),
        tags.writeStream.queryName("ex1_tags").trigger(processingTime=TRIGGER)
            .foreachBatch(describe("tags", "tagTime")).start(),
    ]
    time.sleep(RUN_SECONDS)
    for q in queries:
        q.stop()


# %% [markdown]
# ## Exercise 2: thể loại nào đang hot?
# Join stream ratings với bảng tĩnh movies để lấy genres, tách genres theo "|",
# rồi đếm số lượt đánh giá và điểm trung bình của từng thể loại.

# %%
def ex2():
    hot_genres = (ratings.join(movies, "movieId")
                  .withColumn("genre", F.explode(F.split("genres", r"\|")))
                  .groupBy("genre")
                  .agg(F.count("*").alias("n_ratings"),
                       F.round(F.avg("rating"), 3).alias("avg_rating"))
                  .orderBy(F.desc("n_ratings"), "genre"))
    query = (hot_genres.writeStream.queryName("ex2_hot_genres")
             .outputMode("complete")
             .trigger(processingTime=TRIGGER)
             .format("console").option("truncate", "false").option("numRows", 10)
             .start())
    run(query)


# %% [markdown]
# ## Exercise 3: Trending Now
# Cửa sổ tumbling 5 phút trên eventTime, đếm theo (window, movieId). Spark không hỗ trợ
# hàm cửa sổ như `dense_rank` trực tiếp trên streaming DataFrame, nên xếp hạng trong
# `foreachBatch`: ở chế độ complete, mỗi batch nhận toàn bộ bảng kết quả.

# %%
def ex3():
    counts = (ratings.withWatermark("eventTime", "10 minutes")
              .groupBy(F.window("eventTime", "5 minutes"), "movieId")
              .agg(F.count("*").alias("cnt")))

    titles = movies.select("movieId", "title")
    rank_window = Window.partitionBy("window").orderBy(F.desc("cnt"), F.asc("movieId"))

    def top3(df, batch_id):
        ranked = (df.withColumn("rank", F.dense_rank().over(rank_window))
                    .filter("rank <= 3")
                    .join(titles, "movieId", "left")
                    .select("window", "movieId", "title", "cnt", "rank"))
        print(f"-------- Batch {batch_id}: {ranked.select('window').distinct().count()} "
              f"cửa sổ, tối đa {ranked.groupBy('window').count().agg(F.max('count')).first()[0]} "
              f"dòng/cửa sổ --------")
        # Cửa sổ mới nhất ở trên cùng: đó là "đang thịnh hành".
        ranked.orderBy(F.desc("window.start"), "rank").show(12, truncate=False)

    query = (counts.writeStream.queryName("ex3_trending")
             .outputMode("complete")
             .trigger(processingTime=TRIGGER)
             .foreachBatch(top3)
             .start())
    run(query)
    print("Kế hoạch thực thi (EventTimeWatermark nằm trước bước gom theo cửa sổ):")
    counts.explain()


# %% [markdown]
# ## Exercise 4: Stream-stream join tags và ratings
# Watermark trên cả hai stream, join theo movieId, chế độ append (không gom nhóm).

# %%
def ex4():
    r = (ratings.withWatermark("eventTime", "10 minutes")
         .select("movieId", "userId", "rating", F.col("eventTime").alias("ratingTime")))
    t = (tags.withWatermark("tagTime", "10 minutes")
         .select(F.col("movieId").alias("tagMovieId"), "tag", "tagTime"))

    pairs = (r.join(t, r.movieId == t.tagMovieId, "inner")
              .select("movieId", "tag", "rating", "ratingTime", "tagTime"))

    query = (pairs.writeStream.queryName("ex4_rating_tag")
             .outputMode("append")
             .trigger(processingTime=TRIGGER)
             .format("console").option("truncate", "false").option("numRows", 10)
             .start())
    run(query)
    print("Kế hoạch thực thi (EventTimeWatermark trên cả hai nhánh của phép join):")
    pairs.explain()


# %%
if __name__ == "__main__":
    targets = sys.argv[1:] or ["all"]
    for name in ["ex1", "ex2", "ex3", "ex4"]:
        if "all" in targets or name in targets:
            print(f"\n==================== {name} ====================")
            globals()[name]()
    spark.stop()
