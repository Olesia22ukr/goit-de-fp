"""
Фінальний проєкт, частина 1. Building an End-to-End Streaming Pipeline.
Скрипт 2: стримінг з Kafka + дані атлетів з MySQL -> агрегати -> Kafka і MySQL.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Налаштування підключень
MYSQL_HOST = "jdbc:mysql://217.61.57.46:3306"
MYSQL_USER = os.environ["MYSQL_USER"]          # логін і пароль беруться з файлу .env
MYSQL_PASSWORD = os.environ["MYSQL_PASSWORD"]
MYSQL_DRIVER = "com.mysql.cj.jdbc.Driver"

SOURCE_DB = "olympic_dataset"
TARGET_DB = "neo_data"
TARGET_TABLE = "olesia_petrovska_enriched_athlete_avg"

KAFKA_SERVERS = "kafka:9092"
INPUT_TOPIC = "athlete_event_results"
OUTPUT_TOPIC = "athlete_enriched_agg"

CHECKPOINT_DIR = "/tmp/checkpoints/fp_part1"

PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
    "com.mysql:mysql-connector-j:8.0.33",
])

spark = (
    SparkSession.builder
    .appName("FP_Streaming_Pipeline")
    .config("spark.jars.packages", PACKAGES)
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def read_mysql(table):
    """Зчитує таблицю з MySQL (база olympic_dataset)."""
    return (
        spark.read.format("jdbc")
        .options(
            url=f"{MYSQL_HOST}/{SOURCE_DB}",
            driver=MYSQL_DRIVER,
            dbtable=table,
            user=MYSQL_USER,
            password=MYSQL_PASSWORD,
        )
        .load()
    )


# Етап 1: зчитування фізичних показників атлетів з MySQL-таблиці athlete_bio
bio_df = read_mysql("athlete_bio")

# Етап 2: фільтрація рядків, де зріст або вага порожні чи не є числами
bio_df = (
    bio_df
    .withColumn("height", F.col("height").cast("double"))
    .withColumn("weight", F.col("weight").cast("double"))
    .filter(
        F.col("height").isNotNull() & ~F.isnan("height")
        & F.col("weight").isNotNull() & ~F.isnan("weight")
    )
    .select("athlete_id", "sex", "country_noc", "height", "weight")
    .cache()
)
print(f"Атлетів з коректними зростом і вагою: {bio_df.count()}")

# Етап 3: зчитування результатів змагань з Kafka-топіку athlete_event_results.
# Схему JSON беремо з самої таблиці athlete_event_results у MySQL (один рядок).
events_schema = read_mysql("(SELECT * FROM athlete_event_results LIMIT 1) AS t").schema

events_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("subscribe", INPUT_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 200000)
    .load()
    # Етап 3: JSON -> DataFrame, кожне поле JSON стає окремою колонкою
    .select(F.from_json(F.col("value").cast("string"), events_schema).alias("data"))
    .select("data.*")
    .drop("country_noc")  # країну беремо з athlete_bio, щоб не було двох однакових колонок
)

# Етап 4: об'єднання результатів змагань (Kafka) з даними атлетів (MySQL) за athlete_id
joined_stream = events_stream.join(bio_df, on="athlete_id", how="inner")

# Етап 5: середній зріст і вага для кожної комбінації sport, medal, sex, country_noc + timestamp розрахунку
agg_stream = (
    joined_stream
    .groupBy("sport", "medal", "sex", "country_noc")
    .agg(
        F.avg("height").alias("avg_height"),
        F.avg("weight").alias("avg_weight"),
    )
    .withColumn("timestamp", F.current_timestamp())
)


# Етап 6: стрим даних за допомогою foreachBatch
def foreach_batch_function(batch_df, batch_id):
    batch_df.persist()
    print(f"===== Батч {batch_id}: {batch_df.count()} рядків =====")
    batch_df.show(10, truncate=False)

    # Етап 6.а): запис у вихідний Kafka-топік
    (
        batch_df
        .select(F.to_json(F.struct("*")).alias("value"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("topic", OUTPUT_TOPIC)
        .save()
    )

    # Етап 6.b): запис у базу даних MySQL
    (
        batch_df.write.format("jdbc")
        .options(
            url=f"{MYSQL_HOST}/{TARGET_DB}",
            driver=MYSQL_DRIVER,
            dbtable=TARGET_TABLE,
            user=MYSQL_USER,
            password=MYSQL_PASSWORD,
        )
        .mode("append")
        .save()
    )

    batch_df.unpersist()


query = (
    agg_stream.writeStream
    .outputMode("complete")
    .foreachBatch(foreach_batch_function)
    .option("checkpointLocation", CHECKPOINT_DIR)
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
