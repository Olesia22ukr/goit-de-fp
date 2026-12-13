# Фінальний проєкт з курсу Data Engineering

Виконала: Петровська Олеся Сергіївна

## Частина 1. End-to-End Streaming Pipeline (`part1/`)

Spark і Kafka запускаються локально в Docker (`docker-compose.yml`, `Dockerfile.spark`), дані атлетів і результати змагань беруться з MySQL курсу.

| Файл | Що робить |
|---|---|
| `mysql_to_kafka.py` | Етап 3: читає `olympic_dataset.athlete_event_results` з MySQL і пише в Kafka-топік `athlete_event_results` |
| `streaming_pipeline.py` | Етапи 1–6: `athlete_bio` з MySQL + фільтр зросту/ваги, стрим з Kafka (JSON → колонки), join за `athlete_id`, середні зріст і вага по `sport, medal, sex, country_noc` + `timestamp`, `foreachBatch` у Kafka-топік `athlete_enriched_agg` і в MySQL `neo_data.olesia_petrovska_enriched_athlete_avg` |
| `check_results.py` | виводить на екран дані з вихідного Kafka-топіку і з таблиці MySQL (для скриншотів) |

Запуск: створити `.env` за зразком `env_example.txt`, потім
```
docker compose up -d --build
docker compose exec spark python mysql_to_kafka.py
docker compose exec spark python streaming_pipeline.py
docker compose exec spark python check_results.py
```

## Частина 2. End-to-End Batch Data Lake (`part2/`)

Локальний Airflow 2.5.0 (docker-compose з курсу), образ доповнено Java і PySpark (`Dockerfile`).

| Файл | Що робить |
|---|---|
| `dags/fp_jobs/landing_to_bronze.py` | завантажує csv з FTP (landing) і зберігає parquet у `bronze/{table}` |
| `dags/fp_jobs/bronze_to_silver.py` | чистка тексту для всіх текстових колонок, дедублікація, запис у `silver/{table}` |
| `dags/fp_jobs/silver_to_gold.py` | join `athlete_bio` і `athlete_event_results` за `athlete_id`, середні `weight` і `height` по `sport, medal, sex, country_noc`, колонка `timestamp`, запис у `gold/avg_stats` |
| `dags/project_solution.py` | Airflow DAG `olesia_petrovska_fp_datalake`, який послідовно запускає три скрипти |

## Скриншоти

Папка `screenshots/`, а також звіт `ФП_Петровська_Олеся_Сергіївна.docx`.
