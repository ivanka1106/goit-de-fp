# Final Project Part 2 – Batch Data Lake (Olympic Athletes)

## Опис

Проєкт реалізує простий multi-hop Data Lake (landing → bronze → silver → gold) 
на базі даних про атлетів та їх результати виступів.

Технології:
- Apache Spark (batch jobs)
- Apache Airflow (оркестрація через SparkSubmitOperator)
- Формати даних: CSV → Parquet

## Структура Data Lake

- `data_lake/landing` – сирі CSV-файли, завантажені з FTP
- `data_lake/bronze` – parquet-копії сирих даних
- `data_lake/silver` – очищені та дедупліковані таблиці
- `data_lake/gold/avg_stats` – агрегована аналітична таблиця

## Скрипти

- `landing_to_bronze.py`
  - завантажує `athlete_bio` та `athlete_event_results` з FTP
  - зберігає їх у `data_lake/bronze/{table}` у форматі Parquet

- `bronze_to_silver.py`
  - очищає текстові колонки за допомогою UDF `clean_text`
  - виконує дедублікацію
  - зберігає у `data_lake/silver/{table}`

- `silver_to_gold.py`
  - джойн таблиць `silver/athlete_bio` та `silver/athlete_event_results` по `athlete_id`
  - групує по `sport, medal, sex, country_noc`
  - рахує `avg_weight`, `avg_height`
  - додає `processing_timestamp`
  - зберігає у `data_lake/gold/avg_stats`

- `project_solution.py`
  - Airflow DAG `iva_batch_datalake`
  - послідовно запускає всі три Spark jobs через `SparkSubmitOperator` та з’єднання `spark-default`.

## Локальний запуск (без Airflow)

```bash
# Landing -> Bronze
python dags/iva/landing_to_bronze.py athlete_bio
python dags/iva/landing_to_bronze.py athlete_event_results

# Bronze -> Silver
python dags/iva/bronze_to_silver.py athlete_bio
python dags/iva/bronze_to_silver.py athlete_event_results

# Silver -> Gold
python dags/iva/silver_to_gold.py
