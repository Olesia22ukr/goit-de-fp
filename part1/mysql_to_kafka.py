"""
Фінальний проєкт, частина 1.
Скрипт 1: зчитує таблицю athlete_event_results з MySQL і записує її у Kafka-топік athlete_event_results.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Налаштування підключень
MYSQL_URL = "jdbc:mysql://217.61.57.46:3306/olympic_dataset"
MYSQL_USER = os.environ["MYSQL_USER"]          # логін і пароль беруться з файлу .env
MYSQL_PASSWORD = os.environ["MYSQL_PASSWORD"]
MYSQL_DRIVER = "com.mysql.cj.jdbc.Driver"

KAFKA_SERVERS = "kafka:9092"
INPUT_TOPIC = "athlete_event_results"

PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
    "com.mysql:mysql-connector-j:8.0.33",
])

spark = (
    SparkSession.builder
    .appName("FP_MySQL_to_Kafka")
    .config("spark.jars.packages", PACKAGES)
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Етап 3 (а): зчитування даних з MySQL-таблиці athlete_event_results
events_df = (
    spark.read.format("jdbc")
    .options(
        url=MYSQL_URL,
        driver=MYSQL_DRIVER,
        dbtable="athlete_event_results",
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
    )
    .load()
)

print("Схема athlete_event_results:")
events_df.printSchema()
events_df.show(5, truncate=False)

# Етап 3 (б): запис даних у Kafka-топік athlete_event_results (кожен рядок -> JSON)
(
    events_df
    .select(
        F.col("athlete_id").cast("string").alias("key"),
        F.to_json(F.struct("*")).alias("value"),
    )
    .write.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("topic", INPUT_TOPIC)
    .save()
)

print(f"Записано у топік {INPUT_TOPIC}: {events_df.count()} рядків")
spark.stop()
