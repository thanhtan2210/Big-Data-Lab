# %% [markdown]
# # CO3137 - Lab 04: Spark ML
# Đọc 3 topic `movies`, `ratings`, `tags` từ Kafka và làm 4 bài tập Spark ML:
#
# 1. Phân loại: user có thích phim không (LogisticRegression, AUC).
# 2. Gom cụm phim theo thể loại (KMeans k = 5 và k = 10, silhouette).
# 3. Gợi ý phim bằng ALS (RMSE, top-5 cho user 1, 10, 155).
# 4. (bonus) Tinh chỉnh ALS bằng CrossValidator.
#
#     python lab04.py [ex1] [ex2] [ex3] [ex4]   (mặc định: tất cả; ex4 dùng lại kết quả của ex3)
#
# Địa chỉ broker lấy từ biến môi trường `BOOTSTRAP` (giống Lab 1).

# %%
import os
import sys
import time
from dataclasses import dataclass

import pyspark
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import (BinaryClassificationEvaluator, ClusteringEvaluator,
                                   RegressionEvaluator)
from pyspark.ml.feature import CountVectorizer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.recommendation import ALS, ALSModel
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

# ---------------------------------------------------------------- cấu hình
BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9192,localhost:9292")
SEED = 42
TRAIN_TEST_SPLIT = [0.8, 0.2]
FOCUS_USERS = [1, 10, 155]
FOCUS_MOVIE = 1               # Toy Story (1995)
LIKE_THRESHOLD = 4.0          # rating >= 4.0 -> nhãn "thích"
K_VALUES = (5, 10)
TOP_RECOMMENDATIONS = 5

SCHEMAS = {
    "ratings": {"userId": "INT", "movieId": "INT", "rating": "DOUBLE", "timestamp": "BIGINT"},
    "movies":  {"movieId": "INT", "title": "STRING", "genres": "STRING"},
    "tags":    {"userId": "INT", "movieId": "INT", "tag": "STRING", "timestamp": "BIGINT"},
}
KEYS = {"ratings": ["userId", "movieId"], "movies": ["movieId"],
        "tags": ["userId", "movieId", "tag", "timestamp"]}


def create_spark() -> SparkSession:
    spark = (SparkSession.builder
             .appName("CO3137-Lab04")
             .master("local[*]")
             .config("spark.jars.packages",
                     f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
             .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.setCheckpointDir("/tmp/als-checkpoint")
    return spark


def timed(fn, *args):
    """Gọi fn(*args), trả về (kết quả, số giây đã chạy)."""
    start = time.perf_counter()
    result = fn(*args)
    return result, time.perf_counter() - start


# %% [markdown]
# ## Exercise 0: đọc 3 topic và ép kiểu theo schema

# %%
def load(spark: SparkSession, topic: str) -> DataFrame:
    """Đọc một topic, giải mã JSON theo schema, bỏ bản ghi thiếu khoá hoặc trùng."""
    columns = SCHEMAS[topic]
    json_schema = ", ".join(f"`{c}` STRING" for c in columns)
    raw = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), json_schema).alias("d"))
               .select([F.expr(f"try_cast(trim(d.`{c}`) AS {t})").alias(c)
                        for c, t in columns.items()])
               .dropna(subset=KEYS[topic])
               .dropDuplicates(KEYS[topic])
               .cache())


# %% [markdown]
# ## Exercise 1: user có thích phim không?
# Nhãn = 1 nếu rating >= 4. Đặc trưng: user và movie (one-hot) cùng genres (vector 0/1).

# %%
def classification_pipeline() -> Pipeline:
    return Pipeline(stages=[
        # id là biến phân loại: đổi sang chỉ số rồi one-hot để mô hình không coi id có thứ tự.
        StringIndexer(inputCols=["userId", "movieId"], outputCols=["user_idx", "movie_idx"],
                      handleInvalid="keep"),
        OneHotEncoder(inputCols=["user_idx", "movie_idx"], outputCols=["user_vec", "movie_vec"],
                      handleInvalid="keep"),
        CountVectorizer(inputCol="genre_list", outputCol="genre_vec", binary=True),
        VectorAssembler(inputCols=["user_vec", "movie_vec", "genre_vec"], outputCol="features"),
        LogisticRegression(featuresCol="features", labelCol="label", maxIter=50, regParam=0.01),
    ])


def ex1_classification(spark: SparkSession, ratings: DataFrame, movies: DataFrame) -> None:
    data = (ratings.join(movies.select("movieId", "genre_list"), "movieId")
            .withColumn("label", (F.col("rating") >= LIKE_THRESHOLD).cast("double")))
    train, test = data.randomSplit(TRAIN_TEST_SPLIT, seed=SEED)
    print(f"train={train.count()} test={test.count()} | tỉ lệ nhãn 1: "
          f"{data.agg(F.avg('label')).first()[0]:.3f}")

    model, seconds = timed(classification_pipeline().fit, train)
    auc = BinaryClassificationEvaluator(labelCol="label").evaluate(model.transform(test))
    print(f"AUC trên tập test: {auc:.4f} (huấn luyện {seconds:.1f}s)")

    # Xác suất "thích" của các user cần xem với phim FOCUS_MOVIE, kèm rating thật nếu có.
    focus = (spark.createDataFrame([(u, FOCUS_MOVIE) for u in FOCUS_USERS], ["userId", "movieId"])
             .join(movies.select("movieId", "title", "genre_list"), "movieId"))
    actual = ratings.filter(F.col("movieId") == FOCUS_MOVIE).select("userId", "rating")
    (model.transform(focus)
        .join(actual, "userId", "left")
        .select("userId", "movieId", "title",
                F.round(vector_to_array("probability")[1], 4).alias("p_like"),
                F.col("rating").alias("actual_rating"))
        .orderBy("userId")
        .show(truncate=False))


# %% [markdown]
# ## Exercise 2: gom nhóm phim theo thể loại
# Mỗi phim là một vector 0/1 theo thể loại; so sánh k = 5 và k = 10 bằng silhouette,
# rồi mô tả từng cụm của k tốt hơn bằng 3 thể loại chính và 3 phim nhiều lượt đánh giá nhất.

# %%
def top_k_per_cluster(df: DataFrame, order_by: list, k: int = 3) -> DataFrame:
    position = F.row_number().over(Window.partitionBy("cluster").orderBy(*order_by))
    return df.withColumn("pos", position).filter(F.col("pos") <= k)


def describe_clusters(clustered: DataFrame, ratings: DataFrame) -> DataFrame:
    """Mỗi cụm: số phim, 3 thể loại phổ biến nhất, 3 phim nhiều lượt đánh giá nhất."""
    n_ratings = ratings.groupBy("movieId").agg(F.count("*").alias("n_ratings"))
    with_popularity = clustered.join(n_ratings, "movieId", "left").fillna(0, ["n_ratings"])
    examples = (top_k_per_cluster(with_popularity, [F.desc("n_ratings"), "movieId"])
                .groupBy("cluster").agg(F.collect_list("title").alias("example_titles")))

    genre_counts = (clustered.select("cluster", F.explode("genre_list").alias("genre"))
                    .groupBy("cluster", "genre").count())
    top_genres = (top_k_per_cluster(genre_counts, [F.desc("count"), "genre"])
                  .groupBy("cluster").agg(F.collect_list("genre").alias("top_genres")))

    return (clustered.groupBy("cluster").agg(F.count("*").alias("n_movies"))
            .join(top_genres, "cluster")
            .join(examples, "cluster")
            .orderBy("cluster"))


def ex2_clustering(ratings: DataFrame, movies: DataFrame) -> None:
    features = (CountVectorizer(inputCol="genre_list", outputCol="features", binary=True)
                .fit(movies).transform(movies).cache())
    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster")

    results = {}   # k -> (silhouette, DataFrame đã gán cụm)
    for k in K_VALUES:
        model = KMeans(featuresCol="features", predictionCol="cluster", k=k, seed=SEED)
        clustered = model.fit(features).transform(features).cache()
        results[k] = (evaluator.evaluate(clustered), clustered)
        print(f"k={k}: silhouette = {results[k][0]:.4f}")

    best_k = max(results, key=lambda k: results[k][0])
    print(f"k tốt hơn: {best_k}")
    describe_clusters(results[best_k][1], ratings).show(truncate=False)


# %% [markdown]
# ## Exercise 3: gợi ý phim bằng ALS
# coldStartStrategy="drop" bỏ các dòng test có user/phim chưa thấy khi huấn luyện,
# nếu không RMSE sẽ là NaN.

# %%
@dataclass
class AlsResult:
    """Những gì Exercise 4 cần dùng lại từ Exercise 3."""
    als: ALS
    evaluator: RegressionEvaluator
    train: DataFrame
    test: DataFrame
    rmse: float
    seconds: float


def show_recommendations(spark: SparkSession, model: ALSModel, movies: DataFrame,
                         label: str) -> None:
    users = spark.createDataFrame([(u,) for u in FOCUS_USERS], ["userId"])
    recommendations = (model.recommendForUserSubset(users, TOP_RECOMMENDATIONS)
                       .select("userId", F.posexplode("recommendations").alias("pos", "rec"))
                       .select("userId", (F.col("pos") + 1).alias("rank"), "rec.movieId",
                               F.round("rec.rating", 3).alias("predicted"))
                       .join(movies.select("movieId", "title"), "movieId")
                       .orderBy("userId", "rank"))
    print(label)
    recommendations.show(15, truncate=50)


def ex3_als(spark: SparkSession, ratings: DataFrame, movies: DataFrame) -> AlsResult:
    train, test = (ratings.select("userId", "movieId", "rating")
                   .randomSplit(TRAIN_TEST_SPLIT, seed=SEED))
    train.cache()
    evaluator = RegressionEvaluator(metricName="rmse", labelCol="rating",
                                    predictionCol="prediction")

    # 4 block cho mỗi phía, khớp với 4 lõi CPU của server (dữ liệu chỉ có 610 user).
    als = ALS(userCol="userId", itemCol="movieId", ratingCol="rating", coldStartStrategy="drop",
              rank=10, maxIter=10, regParam=0.1, seed=SEED, numUserBlocks=4, numItemBlocks=4)
    model, seconds = timed(als.fit, train)
    rmse = evaluator.evaluate(model.transform(test))
    print(f"RMSE trên tập test: {rmse:.4f} (huấn luyện {seconds:.1f}s)")

    show_recommendations(spark, model, movies, "Top-5 phim gợi ý (ALS mặc định):")
    return AlsResult(als, evaluator, train, test, rmse, seconds)


# %% [markdown]
# ## Exercise 4 (bonus): tinh chỉnh ALS bằng CrossValidator

# %%
def ex4_tuning(spark: SparkSession, base: AlsResult, movies: DataFrame) -> None:
    als = base.als
    grid = (ParamGridBuilder()
            .addGrid(als.rank, [10, 20])
            .addGrid(als.regParam, [0.05, 0.1, 0.2])
            .build())
    cv = CrossValidator(estimator=als, estimatorParamMaps=grid, evaluator=base.evaluator,
                        numFolds=3, seed=SEED, parallelism=2)
    cv_model, cv_seconds = timed(cv.fit, base.train)

    results = sorted(zip(grid, cv_model.avgMetrics), key=lambda pair: pair[1])  # RMSE tăng dần
    for params, metric in results:
        print(f"rank={params[als.rank]:>2} regParam={params[als.regParam]:.2f} "
              f"-> RMSE trung bình 3 fold = {metric:.4f}")

    best_params = results[0][0]
    best_rmse = base.evaluator.evaluate(cv_model.bestModel.transform(base.test))
    print(f"Tham số tốt nhất: rank={best_params[als.rank]}, regParam={best_params[als.regParam]}")
    print(f"RMSE test trước tinh chỉnh: {base.rmse:.4f} | sau tinh chỉnh: {best_rmse:.4f} "
          f"| chênh lệch: {base.rmse - best_rmse:+.4f}")
    print(f"Thời gian: 1 lần huấn luyện {base.seconds:.1f}s | CrossValidator {cv_seconds:.1f}s "
          f"({len(grid)} bộ tham số x 3 fold)")
    show_recommendations(spark, cv_model.bestModel, movies,
                         "Top-5 phim gợi ý (ALS sau tinh chỉnh):")


# %%
def main(targets: set[str]) -> None:
    spark = create_spark()

    ratings = load(spark, "ratings").filter(F.col("rating").between(0.5, 5.0))
    movies = load(spark, "movies").withColumn("genre_list", F.split("genres", r"\|"))
    tags = load(spark, "tags")
    print("ratings:", ratings.count(), "| movies:", movies.count(), "| tags:", tags.count())
    movies.printSchema()

    if "ex1" in targets:
        ex1_classification(spark, ratings, movies)
    if "ex2" in targets:
        ex2_clustering(ratings, movies)
    if "ex3" in targets or "ex4" in targets:
        als_result = ex3_als(spark, ratings, movies)
        if "ex4" in targets:
            ex4_tuning(spark, als_result, movies)

    spark.stop()


if __name__ == "__main__":
    main(set(sys.argv[1:]) or {"ex1", "ex2", "ex3", "ex4"})
