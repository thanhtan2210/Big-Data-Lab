"""Nạp bộ MovieLens small vào cụm Kafka của nhóm (chỉ dùng khi không có cụm của lớp).

Các bước:
    1. Tải dataset bằng kagglehub và đọc 3 file CSV bằng Spark.
    2. Xoá và tạo lại 3 topic (chờ đến khi xoá xong, vì xoá topic là bất đồng bộ).
    3. Ghi mỗi dòng CSV thành một bản ghi JSON vào topic tương ứng.
    4. Đọc lại từng topic và đối chiếu số bản ghi với file CSV.

Cách chạy:
    python push_to_kafka.py                                  # ratings, movies, tags (Lab 1, Lab 4)
    TOPIC_PREFIX=Lab1_ ORDER_BY_TIME=1 NUM_PARTITIONS=1 \\
        python push_to_kafka.py                              # Lab1_* (Lab 2, Lab 3)

ORDER_BY_TIME=1 ghi ratings và tags theo thứ tự timestamp, để luồng dữ liệu giống một
dòng sự kiện thật (sự kiện xảy ra trước được gửi trước) khi dùng cho Spark Streaming.
Kafka chỉ giữ thứ tự trong từng partition, nên cần NUM_PARTITIONS=1 để giữ thứ tự toàn topic.
"""
import os
import time
from typing import Callable

import kagglehub
import pyspark
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.error import KafkaException
from pyspark.sql import DataFrame, SparkSession

BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9192,localhost:9292")
PREFIX = os.environ.get("TOPIC_PREFIX", "")
ORDER_BY_TIME = os.environ.get("ORDER_BY_TIME") == "1"
NUM_PARTITIONS = int(os.environ.get("NUM_PARTITIONS", "3"))
REPLICATION_FACTOR = 3
DATASET = "grouplens/movielens-latest-small"
DATASETS = ["ratings", "movies", "tags"]
TOPICS = [PREFIX + name for name in DATASETS]


def wait_until(condition: Callable[[], bool], what: str, timeout: int = 60) -> None:
    """Gọi lại `condition` mỗi giây cho đến khi đúng, quá `timeout` giây thì báo lỗi."""
    deadline = time.time() + timeout
    while not condition():
        if time.time() > deadline:
            raise TimeoutError(f"quá {timeout}s vẫn chưa {what}")
        time.sleep(1)


def recreate_topics(admin: AdminClient) -> None:
    """Xoá các topic cũ (nếu có), chờ xoá xong rồi tạo lại."""
    existing = set(admin.list_topics(timeout=10).topics)
    to_delete = [topic for topic in TOPICS if topic in existing]
    if to_delete:
        for topic, future in admin.delete_topics(to_delete, operation_timeout=30).items():
            future.result()
            print("deleted", topic)
        # Xoá topic là bất đồng bộ: nếu tạo lại quá sớm, dữ liệu có thể bị ghi chồng.
        wait_until(lambda: not set(TOPICS) & set(admin.list_topics(timeout=10).topics),
                   "xoá xong topic")

    new_topics = [NewTopic(topic, num_partitions=NUM_PARTITIONS,
                           replication_factor=REPLICATION_FACTOR) for topic in TOPICS]
    for topic, future in admin.create_topics(new_topics).items():
        future.result()
        print("created", topic)


def load_csv_frames(spark: SparkSession) -> dict[str, DataFrame]:
    """Đọc 3 file CSV; trả về dict tên topic -> DataFrame."""
    path = kagglehub.dataset_download(DATASET)
    frames = {}
    for name in DATASETS:
        df = spark.read.csv(f"{path}/{name}.csv", header=True, inferSchema=True)
        if ORDER_BY_TIME and "timestamp" in df.columns:
            # coalesce(1) sau khi sắp xếp: một task duy nhất ghi theo đúng thứ tự thời gian.
            df = df.orderBy("timestamp", "userId", "movieId").coalesce(1)
        frames[PREFIX + name] = df
    return frames


def write_topic(df: DataFrame, topic: str) -> None:
    """Ghi mỗi dòng thành một chuỗi JSON trong cột `value` của Kafka."""
    (df.selectExpr("to_json(struct(*)) AS value")
       .write.format("kafka")
       .option("kafka.bootstrap.servers", BOOTSTRAP)
       .option("topic", topic)
       .save())


def count_topic(spark: SparkSession, topic: str) -> int:
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .load()
            .count())


def verify_counts(spark: SparkSession, frames: dict[str, DataFrame]) -> None:
    """Dừng chương trình nếu số bản ghi trong Kafka khác số dòng của file CSV."""
    for topic, df in frames.items():
        expected, actual = df.count(), count_topic(spark, topic)
        status = "OK" if actual == expected else "SAI"
        print(f"{topic:13s} csv={expected:>7d} kafka={actual:>7d} {status}")
        if actual != expected:
            raise SystemExit(f"Topic {topic} không khớp số bản ghi, hãy chạy lại script.")


def main() -> None:
    spark = (SparkSession.builder
             .appName("CO3137-Lab01-push")
             .master("local[*]")
             .config("spark.jars.packages",
                     f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    frames = load_csv_frames(spark)

    try:
        recreate_topics(AdminClient({"bootstrap.servers": BOOTSTRAP}))
    except KafkaException as error:
        raise SystemExit(f"Không tạo lại được topic: {error}")

    for topic, df in frames.items():
        write_topic(df, topic)

    verify_counts(spark, frames)
    spark.stop()


if __name__ == "__main__":
    main()
