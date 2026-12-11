# %% [markdown]
# # CO3137 - Lab 01: Kafka & Spark
# Đọc 3 topic `ratings`, `movies`, `tags` từ Kafka, làm sạch dữ liệu và trả lời 4 câu hỏi của đề.
#
# Địa chỉ broker lấy từ biến môi trường `BOOTSTRAP`:
# - cụm của lớp: `BOOTSTRAP=10.1.1.10:30090,10.1.1.27:30091,10.1.1.203:30092`
# - cụm local (compose.yml + push_to_kafka.py): để mặc định.

# %%
import os

import pyspark
from confluent_kafka.admin import AdminClient
from pyspark.sql import SparkSession, functions as F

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

# %% [markdown]
# ## 1. Kết nối 3 broker

# %%
BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9192,localhost:9292")

md = AdminClient({"bootstrap.servers": BOOTSTRAP}).list_topics(timeout=10)
print("Brokers:", sorted(f"{b.id}@{b.host}:{b.port}" for b in md.brokers.values()))
for name in ["ratings", "movies", "tags"]:
    print(f"topic {name}: {len(md.topics[name].partitions)} partitions")

# %% [markdown]
# ## 2. Đọc dữ liệu thô và tìm lỗi định dạng

# %%
def read_topic(topic):
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load())

raw = {t: read_topic(t).cache() for t in ["ratings", "movies", "tags"]}

raw["ratings"].printSchema()
raw["ratings"].select("value").show(2, truncate=False)
raw["ratings"].selectExpr("CAST(value AS STRING) AS value").show(2, truncate=False)

# %% [markdown]
# ## 3. Giải mã và làm sạch
# Cột `value` là mảng byte. Ép sang chuỗi, đọc JSON với mọi trường kiểu chuỗi
# (để không mất dữ liệu nếu producer ghi số dưới dạng chuỗi), rồi ép kiểu bằng
# `try_cast`: giá trị sai kiểu thành `null` thay vì làm hỏng cả job.

# %%
SCHEMAS = {
    "ratings": {"userId": "INT", "movieId": "INT", "rating": "DOUBLE", "timestamp": "BIGINT"},
    "movies":  {"movieId": "INT", "title": "STRING", "genres": "STRING"},
    "tags":    {"userId": "INT", "movieId": "INT", "tag": "STRING", "timestamp": "BIGINT"},
}
KEYS = {"ratings": ["userId", "movieId"], "movies": ["movieId"],
        "tags": ["userId", "movieId", "tag", "timestamp"]}

def parse(topic):
    cols = SCHEMAS[topic]
    json_schema = ", ".join(f"`{c}` STRING" for c in cols)
    parsed = (raw[topic]
              .select(F.from_json(F.col("value").cast("string"), json_schema).alias("d"))
              .select([F.expr(f"try_cast(trim(d.`{c}`) AS {t})").alias(c) for c, t in cols.items()]))
    return parsed

def clean(topic):
    df = parse(topic)
    total = df.count()
    valid = df.dropna(subset=KEYS[topic])
    if topic == "ratings":
        valid = valid.filter(F.col("rating").between(0.5, 5.0))
    if topic == "tags":
        valid = valid.filter(F.length(F.trim("tag")) > 0)
    n_valid = valid.count()
    deduped = valid.dropDuplicates(KEYS[topic]).cache()
    n_final = deduped.count()
    print(f"{topic:8s} raw={total:>7d} invalid={total - n_valid:>6d} "
          f"duplicate={n_valid - n_final:>7d} final={n_final:>7d}")
    return deduped

ratings, movies, tags = clean("ratings"), clean("movies"), clean("tags")
ratings.show(3)

# %% [markdown]
# ## 4. Top 5 phim có điểm trung bình cao nhất (hơn 30 lượt đánh giá)

# %%
movie_stats = (ratings.groupBy("movieId")
               .agg(F.avg("rating").alias("avg_rating"), F.count("*").alias("n_ratings"))
               .cache())

top5 = (movie_stats.filter("n_ratings > 30")
        .orderBy(F.desc("avg_rating"), F.desc("n_ratings"), "movieId")
        .limit(5)
        .join(movies.select("movieId", "title"), "movieId", "left")
        .select("movieId", "title", F.round("avg_rating", 3).alias("avg_rating"), "n_ratings")
        .orderBy(F.desc("avg_rating"), F.desc("n_ratings"), "movieId"))
top5.show(truncate=False)

# %% [markdown]
# ## 5. 5 tag gắn với điểm trung bình thấp nhất
# Điểm của một tag là trung bình mọi lượt đánh giá của các phim mang tag đó.
# Tag được chuẩn hoá (chữ thường, bỏ khoảng trắng), mỗi cặp (phim, tag) chỉ tính một lần.

# %%
movie_tags = tags.select("movieId", F.lower(F.trim("tag")).alias("tag")).distinct()

tag_stats = (movie_tags.join(ratings, "movieId")
             .groupBy("tag")
             .agg(F.avg("rating").alias("avg_rating"),
                  F.countDistinct("movieId").alias("n_movies"),
                  F.count("*").alias("n_ratings"))
             .cache())

worst5 = tag_stats.orderBy("avg_rating", F.desc("n_ratings"), "tag").limit(5)
worst5.select("tag", F.round("avg_rating", 3).alias("avg_rating"), "n_movies", "n_ratings") \
      .show(truncate=False)

# %% [markdown]
# ## 6. Phim mang các tag này có thật sự bị chấm thấp?

# %%
worst_tags = [r["tag"] for r in worst5.collect()]

detail = (movie_tags.filter(F.col("tag").isin(worst_tags))
          .join(movie_stats, "movieId")
          .join(movies.select("movieId", "title"), "movieId", "left")
          .select("tag", "movieId", "title",
                  F.round("avg_rating", 3).alias("avg_rating"), "n_ratings")
          .orderBy("tag", "avg_rating"))
detail.show(50, truncate=False)

print("Số phim mang mỗi tag:")
detail.groupBy("tag").agg(F.count("*").alias("n_movies"),
                          F.sum("n_ratings").alias("total_ratings")).orderBy("tag").show()

print("Điểm trung bình toàn bộ dữ liệu:")
ratings.agg(F.round(F.avg("rating"), 3).alias("global_avg"),
            F.count("*").alias("n_ratings")).show()

print("Phân bố số phim của mỗi tag:")
tag_stats.groupBy("n_movies").count().orderBy("n_movies").show(10)

print("Kiểm chứng: 5 tag thấp nhất khi tag phải gắn với ít nhất 5 phim")
(tag_stats.filter("n_movies >= 5")
    .orderBy("avg_rating", F.desc("n_ratings"), "tag")
    .select("tag", F.round("avg_rating", 3).alias("avg_rating"), "n_movies", "n_ratings")
    .show(5, truncate=False))

# %%
spark.stop()
