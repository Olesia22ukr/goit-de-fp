"""
Фінальний проєкт, частина 2. Етап 1: landing -> bronze.
Завантажує csv-файли з FTP-сервера (landing) і зберігає їх у форматі parquet у bronze/{table}.
"""
import os

import requests
from pyspark.sql import SparkSession

BASE_DIR = "/opt/airflow/data"
FTP_URL = "https://ftp.goit.study/neoversity/{table}.csv"
TABLES = ["athlete_bio", "athlete_event_results"]


def download_data(table):
    """Етап 1.1: завантаження файлу з FTP-сервера в оригінальному форматі csv (landing zone)."""
    landing_dir = os.path.join(BASE_DIR, "landing")
    os.makedirs(landing_dir, exist_ok=True)
    local_path = os.path.join(landing_dir, f"{table}.csv")

    url = FTP_URL.format(table=table)
    print(f"Завантаження {url}")
    response = requests.get(url, timeout=600)
    response.raise_for_status()
    with open(local_path, "wb") as f:
        f.write(response.content)
    print(f"Файл збережено: {local_path}")
    return local_path


spark = (
    SparkSession.builder
    .appName("LandingToBronze")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

for table in TABLES:
    csv_path = download_data(table)

    # Етап 1.2: читання csv за допомогою Spark
    df = (
        spark.read
        .option("header", True)
        .option("quote", '"')
        .option("escape", '"')
        .csv(csv_path)
    )

    # Етап 1.3: збереження у форматі parquet у папку bronze/{table}
    output_path = os.path.join(BASE_DIR, "bronze", table)
    df.write.mode("overwrite").parquet(output_path)

    print(f"Таблиця {table}: {df.count()} рядків збережено у {output_path}")
    df.show()

spark.stop()
