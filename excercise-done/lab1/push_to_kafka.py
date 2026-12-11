"""Nạp bộ MovieLens small vào cụm Kafka local (chỉ dùng khi không có cụm của lớp).

Mỗi lần chạy sẽ xoá và tạo lại 3 topic, rồi kiểm tra số bản ghi trong Kafka
khớp đúng với file CSV, để tránh việc dữ liệu bị ghi chồng nhiều lần.

    python push_to_kafka.py                               # topic ratings, movies, tags (Lab 1, Lab 4)
    TOPIC_PREFIX=Lab1_ ORDER_BY_TIME=1 NUM_PARTITIONS=1 python push_to_kafka.py  # Lab1_* (Lab 2, 3)

ORDER_BY_TIME=1 ghi ratings và tags theo thứ tự timestamp, để luồng dữ liệu giống một
dòng sự kiện thật (sự kiện xảy ra trước được gửi trước) khi dùng cho Spark Streaming.
Kafka chỉ giữ thứ tự trong từng partition, nên cần NUM_PARTITIONS=1 để giữ thứ tự toàn topic.
"""
import os
import time

import kagglehub
import pyspark
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.error import KafkaException
from pyspark.sql import SparkSession

BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9192,localhost:9292")
PREFIX = os.environ.get("TOPIC_PREFIX", "")
ORDER_BY_TIME = os.environ.get("ORDER_BY_TIME") == "1"
NUM_PARTITIONS = int(os.environ.get("NUM_PARTITIONS", "3"))
DATASETS = ["ratings", "movies", "tags"]
TOPICS = [PREFIX + d for d in DATASETS]


def wait_until(cond, what, timeout=60):
    deadline = time.time() + timeout
    while not cond():
        if time.time() > deadline:
            raise TimeoutError(f"quá {timeout}s vẫn chưa {what}")
        time.sleep(1)


def recreate_topics(admin):
    existing = set(admin.list_topics(timeout=10).topics)
    to_delete = [t for t in TOPICS if t in existing]
    if to_delete:
        for t, f in admin.delete_topics(to_delete, operation_timeout=30).items():
            f.result()
            print("deleted", t)
        # Xoá topic là bất đồng bộ: chờ đến khi broker không còn thấy topic nữa.
        wait_until(lambda: not set(TOPICS) & set(admin.list_topics(timeout=10).topics),
                   "xoá xong topic")

    new_topics = [NewTopic(t, num_partitions=NUM_PARTITIONS, replication_factor=3) for t in TOPICS]
    for t, f in admin.create_topics(new_topics).items():
        f.result()
        print("created", t)


def main():
    spark = (SparkSession.builder
             .appName("CO3137-Lab01-push")
             .master("local[*]")
             .config("spark.jars.packages",
                     f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    path = kagglehub.dataset_download("grouplens/movielens-latest-small")
    frames = {}
    for d in DATASETS:
        df = spark.read.csv(f"{path}/{d}.csv", header=True, inferSchema=True)
        if ORDER_BY_TIME and "timestamp" in df.columns:
            # coalesce(1) sau khi sắp xếp: một task duy nhất ghi theo đúng thứ tự thời gian.
            df = df.orderBy("timestamp", "userId", "movieId").coalesce(1)
        frames[PREFIX + d] = df

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        recreate_topics(admin)
    except KafkaException as e:
        raise SystemExit(f"Không tạo lại được topic: {e}")

    for topic, df in frames.items():
        (df.selectExpr("to_json(struct(*)) AS value")
           .write.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("topic", topic)
           .save())

    # Đọc lại để chắc chắn mỗi topic có đúng số bản ghi như file CSV.
    for topic, df in frames.items():
        expected = df.count()
        actual = (spark.read.format("kafka")
                  .option("kafka.bootstrap.servers", BOOTSTRAP)
                  .option("subscribe", topic)
                  .load().count())
        status = "OK" if actual == expected else "SAI"
        print(f"{topic:13s} csv={expected:>7d} kafka={actual:>7d} {status}")
        if actual != expected:
            raise SystemExit(f"Topic {topic} không khớp số bản ghi, hãy chạy lại script.")

    spark.stop()


if __name__ == "__main__":
    main()
