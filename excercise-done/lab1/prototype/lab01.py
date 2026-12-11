# %%
import time
import kagglehub
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, LongType, StringType

spark = (SparkSession.builder
    .appName("CO3137-Lab01-local")
    .master("local[*]")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

print("Spark", spark.version, "| cores:", spark.sparkContext.defaultParallelism)

# %%
BOOTSTRAP = "localhost:9092,localhost:9192,localhost:9292"
admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
md = admin.list_topics(timeout=10)
print("Brokers:", sorted(f"{b.id}@{b.host}:{b.port}" for b in md.brokers.values()))

# %%
path = kagglehub.dataset_download("grouplens/movielens-latest-small")
df_ratings = spark.read.csv(path + "/ratings.csv", header=True, inferSchema=True)
df_movies  = spark.read.csv(path + "/movies.csv",  header=True, inferSchema=True)
df_tags    = spark.read.csv(path + "/tags.csv",    header=True, inferSchema=True)
print(df_ratings.count(), df_movies.count(), df_tags.count())

# %%
admin.delete_topics(["ratings", "movies", "tags"], operation_timeout=10)
time.sleep(3)

fs = admin.create_topics([NewTopic(t, num_partitions=3, replication_factor=3)
                          for t in ["ratings", "movies", "tags"]])
for t, f in fs.items():
    try: f.result(); print("created", t)
    except Exception as e: print(t, "→", e)

# %%
for name, df in [("ratings", df_ratings), ("movies", df_movies), ("tags", df_tags)]:
    (df.selectExpr("to_json(struct(*)) AS value")
       .write.format("kafka")
       .option("kafka.bootstrap.servers", BOOTSTRAP)
       .option("topic", name)
       .save())
    print("pushed", name)

# %%
def read_topic(topic):
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load())

raw_ratings = read_topic("ratings")
raw_ratings.printSchema()
raw_ratings.select("value").show(2, truncate=False)
raw_ratings.selectExpr("CAST(value AS STRING) AS raw").show(2, truncate=False)

# %%
ratings_schema = StructType([StructField("userId", IntegerType()), StructField("movieId", IntegerType()),
                             StructField("rating", DoubleType()),  StructField("timestamp", LongType())])
movies_schema  = StructType([StructField("movieId", IntegerType()), StructField("title", StringType()),
                             StructField("genres", StringType())])
tags_schema    = StructType([StructField("userId", IntegerType()), StructField("movieId", IntegerType()),
                             StructField("tag", StringType()),     StructField("timestamp", LongType())])

def parse(raw_df, schema):
    return (raw_df.select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
                  .select("d.*"))

ratings = parse(raw_ratings, ratings_schema).cache()
movies  = parse(read_topic("movies"), movies_schema).cache()
tags    = parse(read_topic("tags"),   tags_schema).cache()

print("ratings:", ratings.count(), "| null:", ratings.filter("rating IS NULL").count())
print("partitions:", ratings.rdd.getNumPartitions())
ratings.show(3)

# %%
movie_stats = (ratings.groupBy("movieId")
               .agg(F.round(F.avg("rating"), 3).alias("avg_rating"),
                    F.count("*").alias("n_ratings"))
               .cache())

top5 = (movie_stats.filter("n_ratings > 30")
        .orderBy(F.desc("avg_rating"), "movieId").limit(5)
        .join(movies, "movieId")
        .orderBy(F.desc("avg_rating")).distinct())
top5.show(truncate=False)

# %%
movie_stats = (ratings.groupBy("movieId")
               .agg(F.round(F.avg("rating"), 3).alias("avg_rating"),
                    F.count("*").alias("n_ratings"))
               .cache())

top5 = (movie_stats.filter("n_ratings > 30")
        .orderBy(F.desc("avg_rating"), "movieId").limit(5)
        .join(movies, "movieId")
        .orderBy(F.desc("avg_rating")))
top5.show(truncate=False)

# %%
movie_tags = tags.select("movieId", F.lower(F.trim("tag")).alias("tag")).distinct()

tag_stats = (movie_tags.join(ratings, "movieId")
             .groupBy("tag")
             .agg(F.round(F.avg("rating"), 3).alias("avg_rating"),
                  F.countDistinct("movieId").alias("n_movies"),
                  F.count("*").alias("n_ratings")))

worst5 = tag_stats.orderBy("avg_rating", "tag").limit(5)
worst5.show(truncate=False)

# %%
worst_tags = [r["tag"] for r in worst5.collect()]

detail = (movie_tags.filter(F.col("tag").isin(worst_tags))
          .join(movie_stats, "movieId").join(movies, "movieId")
          .select("tag", "movieId", "title", "avg_rating", "n_ratings")
          .orderBy("tag", "avg_rating").distinct())
detail.show(50, truncate=False)

print("Số phim gắn với mỗi tag:")
detail.groupBy("tag").agg(F.count("*").alias("n_movies"),
                          F.sum("n_ratings").alias("total_ratings")).show()

print("Điểm trung bình toàn bộ dataset:")
ratings.agg(F.round(F.avg("rating"), 3).alias("global_avg")).show()

print("Kiểm chứng: 5 tag thấp nhất khi chỉ xét tag gắn với ít nhất 5 phim")
tag_stats.filter("n_movies >= 5").orderBy("avg_rating").show(5, truncate=False)


