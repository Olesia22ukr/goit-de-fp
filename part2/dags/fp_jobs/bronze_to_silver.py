"""
Фінальний проєкт, частина 2. Етап 2: bronze -> silver.
Читає таблиці з bronze, чистить текстові колонки, видаляє дублікати і записує у silver/{table}.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

BASE_DIR = "/opt/airflow/data"
TABLES = ["athlete_bio", "athlete_event_results"]


def clean_text(column):
    """Функція чистки тексту: залишає лише латинські літери, цифри та символи , . \\ " '"""
    return F.regexp_replace(column, r"[^a-zA-Z0-9,.\\\"']", "")


spark = (
    SparkSession.builder
    .appName("BronzeToSilver")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

for table in TABLES:
    # Етап 2.1: читання таблиці з bronze
    df = spark.read.parquet(os.path.join(BASE_DIR, "bronze", table))

    # Етап 2.2: чистка тексту для всіх текстових колонок
    text_columns = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
    for col_name in text_columns:
        df = df.withColumn(col_name, clean_text(F.col(col_name)))

    # Етап 2.3: дедублікація рядків
    rows_before = df.count()
    df = df.dropDuplicates()
    rows_after = df.count()

    # Етап 2.4: запис таблиці у silver/{table}
    output_path = os.path.join(BASE_DIR, "silver", table)
    df.write.mode("overwrite").parquet(output_path)

    print(f"Таблиця {table}: було {rows_before} рядків, після дедублікації {rows_after}. Збережено у {output_path}")
    df.show()

spark.stop()
