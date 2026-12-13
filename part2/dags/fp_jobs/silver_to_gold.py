"""
Фінальний проєкт, частина 2. Етап 3: silver -> gold.
Об'єднує athlete_bio та athlete_event_results, рахує середні зріст і вагу та записує у gold/avg_stats.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = "/opt/airflow/data"

spark = (
    SparkSession.builder
    .appName("SilverToGold")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Етап 3.1: читання двох таблиць silver/athlete_bio та silver/athlete_event_results
bio_df = spark.read.parquet(os.path.join(BASE_DIR, "silver", "athlete_bio"))
events_df = spark.read.parquet(os.path.join(BASE_DIR, "silver", "athlete_event_results"))

# зріст і вага з тексту -> числа, рядки без коректних значень відкидаємо
bio_df = (
    bio_df
    .withColumn("height", F.col("height").cast("double"))
    .withColumn("weight", F.col("weight").cast("double"))
    .filter(
        F.col("height").isNotNull() & ~F.isnan("height")
        & F.col("weight").isNotNull() & ~F.isnan("weight")
    )
    .select("athlete_id", "sex", "country_noc", "height", "weight")
)

# Етап 3.2: join за колонкою athlete_id (країну беремо з athlete_bio)
joined_df = events_df.drop("country_noc").join(bio_df, on="athlete_id", how="inner")

# Етап 3.3: середні weight і height для кожної комбінації sport, medal, sex, country_noc
# Етап 3.4: колонка timestamp з часовою міткою виконання програми
gold_df = (
    joined_df
    .groupBy("sport", "medal", "sex", "country_noc")
    .agg(
        F.avg("weight").alias("avg_weight"),
        F.avg("height").alias("avg_height"),
    )
    .withColumn("timestamp", F.current_timestamp())
)

# Етап 3.5: запис у gold/avg_stats
output_path = os.path.join(BASE_DIR, "gold", "avg_stats")
gold_df.write.mode("overwrite").parquet(output_path)

print(f"gold/avg_stats: {gold_df.count()} рядків збережено у {output_path}")
gold_df.show()

spark.stop()
