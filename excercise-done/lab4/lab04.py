# %% [markdown]
# # CO3137 - Lab 04: Spark ML
# Đọc 3 topic `movies`, `ratings`, `tags` từ Kafka và làm 4 bài tập Spark ML.
#
#     python lab04.py [ex1] [ex2] [ex3] [ex4]   (mặc định: tất cả; ex4 dùng lại mô hình của ex3)
#
# Địa chỉ broker lấy từ biến môi trường `BOOTSTRAP` (giống Lab 1).

# %%
import os
import sys
import time

import pyspark
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import (BinaryClassificationEvaluator, ClusteringEvaluator,
                                   RegressionEvaluator)
from pyspark.ml.feature import CountVectorizer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.recommendation import ALS
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import SparkSession, Window, functions as F

BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9192,localhost:9292")
SEED = 42
FOCUS_USERS = [1, 10, 155]
TARGETS = set(sys.argv[1:]) or {"ex1", "ex2", "ex3", "ex4"}
if "ex4" in TARGETS:
    TARGETS.add("ex3")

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

def load(topic):
    cols = SCHEMAS[topic]
    json_schema = ", ".join(f"`{c}` STRING" for c in cols)
    raw = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), json_schema).alias("d"))
               .select([F.expr(f"try_cast(trim(d.`{c}`) AS {t})").alias(c) for c, t in cols.items()])
               .dropna(subset=KEYS[topic])
               .dropDuplicates(KEYS[topic])
               .cache())

ratings = load("ratings").filter(F.col("rating").between(0.5, 5.0))
movies = load("movies").withColumn("genre_list", F.split("genres", r"\|"))
tags = load("tags")
print("ratings:", ratings.count(), "| movies:", movies.count(), "| tags:", tags.count())
movies.printSchema()

# %% [markdown]
# ## Exercise 1: user có thích phim không?
# Nhãn = 1 nếu rating >= 4. Đặc trưng: user và movie (one-hot) cùng genres (0/1).

# %%
if 'ex1' in TARGETS:
    data = (ratings.join(movies.select("movieId", "genre_list"), "movieId")
            .withColumn("label", (F.col("rating") >= 4.0).cast("double")))
    train, test = data.randomSplit([0.8, 0.2], seed=SEED)
    print(f"train={train.count()} test={test.count()} | tỉ lệ nhãn 1: "
          f"{data.agg(F.avg('label')).first()[0]:.3f}")

    clf_pipeline = Pipeline(stages=[
        StringIndexer(inputCols=["userId", "movieId"], outputCols=["user_idx", "movie_idx"],
                      handleInvalid="keep"),
        OneHotEncoder(inputCols=["user_idx", "movie_idx"], outputCols=["user_vec", "movie_vec"],
                      handleInvalid="keep"),
        CountVectorizer(inputCol="genre_list", outputCol="genre_vec", binary=True),
        VectorAssembler(inputCols=["user_vec", "movie_vec", "genre_vec"], outputCol="features"),
        LogisticRegression(featuresCol="features", labelCol="label", maxIter=50, regParam=0.01),
    ])

    start = time.perf_counter()
    clf_model = clf_pipeline.fit(train)
    clf_seconds = time.perf_counter() - start
    auc = BinaryClassificationEvaluator(labelCol="label").evaluate(clf_model.transform(test))
    print(f"AUC trên tập test: {auc:.4f} (huấn luyện {clf_seconds:.1f}s)")

    focus = (spark.createDataFrame([(u, 1) for u in FOCUS_USERS], ["userId", "movieId"])
             .join(movies.select("movieId", "title", "genre_list"), "movieId"))
    actual = ratings.filter(F.col("movieId") == 1).select("userId", "rating")
    (clf_model.transform(focus)
        .join(actual, "userId", "left")
        .select("userId", "movieId", "title",
                F.round(vector_to_array("probability")[1], 4).alias("p_like"),
                F.col("rating").alias("actual_rating"))
        .orderBy("userId")
        .show(truncate=False))

# %% [markdown]
# ## Exercise 2: gom nhóm phim theo thể loại

# %%
if 'ex2' in TARGETS:
    genre_features = (CountVectorizer(inputCol="genre_list", outputCol="features", binary=True)
                      .fit(movies).transform(movies).cache())
    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster")

    results = {}
    for k in (5, 10):
        model = KMeans(featuresCol="features", predictionCol="cluster", k=k, seed=SEED).fit(genre_features)
        clustered = model.transform(genre_features).cache()
        results[k] = (evaluator.evaluate(clustered), clustered)
        print(f"k={k}: silhouette = {results[k][0]:.4f}")

    best_k = max(results, key=lambda k: results[k][0])
    clustered = results[best_k][1]
    print(f"k tốt hơn: {best_k}")

    n_ratings = ratings.groupBy("movieId").agg(F.count("*").alias("n_ratings"))
    by_popularity = Window.partitionBy("cluster").orderBy(F.desc("n_ratings"), "movieId")
    examples = (clustered.join(n_ratings, "movieId", "left").fillna(0, ["n_ratings"])
                .withColumn("pos", F.row_number().over(by_popularity))
                .filter("pos <= 3")
                .groupBy("cluster").agg(F.collect_list("title").alias("example_titles")))
    top_genres = (clustered.select("cluster", F.explode("genre_list").alias("genre"))
                  .groupBy("cluster", "genre").count()
                  .withColumn("pos", F.row_number().over(
                      Window.partitionBy("cluster").orderBy(F.desc("count"), "genre")))
                  .filter("pos <= 3")
                  .groupBy("cluster").agg(F.collect_list("genre").alias("top_genres")))
    (clustered.groupBy("cluster").agg(F.count("*").alias("n_movies"))
        .join(top_genres, "cluster").join(examples, "cluster")
        .orderBy("cluster")
        .show(truncate=False))

# %% [markdown]
# ## Exercise 3: gợi ý phim bằng ALS

# %%
if 'ex3' in TARGETS:
    train_r, test_r = ratings.select("userId", "movieId", "rating").randomSplit([0.8, 0.2], seed=SEED)
    train_r.cache()
    rmse_eval = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction")

    als = ALS(userCol="userId", itemCol="movieId", ratingCol="rating", coldStartStrategy="drop",
              rank=10, maxIter=10, regParam=0.1, seed=SEED,
              numUserBlocks=4, numItemBlocks=4)
    start = time.perf_counter()
    als_model = als.fit(train_r)
    als_seconds = time.perf_counter() - start
    rmse = rmse_eval.evaluate(als_model.transform(test_r))
    print(f"RMSE trên tập test: {rmse:.4f} (huấn luyện {als_seconds:.1f}s)")

    def show_recommendations(model, label):
        users = spark.createDataFrame([(u,) for u in FOCUS_USERS], ["userId"])
        recs = (model.recommendForUserSubset(users, 5)
                .select("userId", F.posexplode("recommendations").alias("pos", "rec"))
                .select("userId", (F.col("pos") + 1).alias("rank"), "rec.movieId",
                        F.round("rec.rating", 3).alias("predicted"))
                .join(movies.select("movieId", "title"), "movieId")
                .orderBy("userId", "rank"))
        print(label)
        recs.show(15, truncate=50)

    show_recommendations(als_model, "Top-5 phim gợi ý (ALS mặc định):")

# %% [markdown]
# ## Exercise 4 (bonus): tinh chỉnh ALS bằng CrossValidator

# %%
if 'ex4' in TARGETS:
    grid = (ParamGridBuilder()
            .addGrid(als.rank, [10, 20])
            .addGrid(als.regParam, [0.05, 0.1, 0.2])
            .build())
    cv = CrossValidator(estimator=als, estimatorParamMaps=grid, evaluator=rmse_eval,
                        numFolds=3, seed=SEED, parallelism=2)
    start = time.perf_counter()
    cv_model = cv.fit(train_r)
    cv_seconds = time.perf_counter() - start

    for params, metric in sorted(zip(grid, cv_model.avgMetrics), key=lambda x: x[1]):
        print(f"rank={params[als.rank]:>2} regParam={params[als.regParam]:.2f} "
              f"-> RMSE trung bình 3 fold = {metric:.4f}")

    best = cv_model.bestModel
    best_params = min(zip(grid, cv_model.avgMetrics), key=lambda x: x[1])[0]
    best_rmse = rmse_eval.evaluate(best.transform(test_r))
    print(f"Tham số tốt nhất: rank={best_params[als.rank]}, regParam={best_params[als.regParam]}")
    print(f"RMSE test trước tinh chỉnh: {rmse:.4f} | sau tinh chỉnh: {best_rmse:.4f} "
          f"| chênh lệch: {rmse - best_rmse:+.4f}")
    print(f"Thời gian: 1 lần huấn luyện {als_seconds:.1f}s | CrossValidator {cv_seconds:.1f}s "
          f"({len(grid)} bộ tham số x 3 fold)")
    show_recommendations(best, "Top-5 phim gợi ý (ALS sau tinh chỉnh):")

# %%
spark.stop()
