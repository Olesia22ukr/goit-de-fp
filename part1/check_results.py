"""
Фінальний проєкт, частина 1.
Перевірка результатів: виводить на екран дані з вихідного Kafka-топіку і з таблиці в MySQL.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

MYSQL_URL = "jdbc:mysql://217.61.57.46:3306/neo_data"
MYSQL_USER = os.environ["MYSQL_USER"]
MYSQL_PASSWORD = os.environ["MYSQL_PASSWORD"]
TARGET_TABLE = "olesia_petrovska_enriched_athlete_avg"

KAFKA_SERVERS = "kafka:9092"
OUTPUT_TOPIC = "athlete_enriched_agg"

PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
    "com.mysql:mysql-connector-j:8.0.33",
])

spark = (
    SparkSession.builder
    .appName("FP_Check_Results")
    .config("spark.jars.packages", PACKAGES)
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# Дані з вихідного Kafka-топіку athlete_enriched_agg (результат Етапу 6.а)
out_schema = StructType([
    StructField("sport", StringType()),
    StructField("medal", StringType()),
    StructField("sex", StringType()),
    StructField("country_noc", StringType()),
    StructField("avg_height", DoubleType()),
    StructField("avg_weight", DoubleType()),
    StructField("timestamp", StringType()),
])

kafka_df = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("subscribe", OUTPUT_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

print("\n========== Kafka-топік athlete_enriched_agg ==========")
print(f"Повідомлень у топіку: {kafka_df.count()}")
kafka_df.select(
    "offset",
    F.from_json(F.col("value").cast("string"), out_schema).alias("data"),
).select("offset", "data.*").orderBy(F.desc("offset")).show(15, truncate=False)

# Дані з таблиці MySQL neo_data.olesia_petrovska_enriched_athlete_avg (результат Етапу 6.b)
mysql_df = (
    spark.read.format("jdbc")
    .options(
        url=MYSQL_URL,
        driver="com.mysql.cj.jdbc.Driver",
        dbtable=TARGET_TABLE,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
    )
    .load()
)

print(f"\n========== MySQL-таблиця neo_data.{TARGET_TABLE} ==========")
print(f"Рядків у таблиці: {mysql_df.count()}")
mysql_df.orderBy(F.desc("timestamp")).show(15, truncate=False)

spark.stop()
