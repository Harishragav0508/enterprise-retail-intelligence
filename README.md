# Enterprise Real-Time Retail Intelligence Platform

End-to-end local data engineering pipeline built with **Apache Kafka**, **Python**, **Medallion ETL (Bronze / Silver / Gold)**, **SQLite Warehouse**, and **Flask**.

## Architecture
Kafka (retail_orders, retail_payments, retail_inventory) -> Bronze (JSONL) -> Silver (Deduplicated JSONL) -> Gold (KPIs & City Revenue) -> SQLite (retail.db) -> Flask Dashboard

## Quick Start
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install kafka-python faker flask

# 1. Producer & Bronze consumer
python data_generator\producer.py
python spark_jobs\stream_processor.py

# 2. Silver & Gold ETL
python etl_jobs\transform_medallion.py

# 3. Load SQLite Warehouse
python warehouse\load_gold.py

# 4. Run Dashboard
python dashboard\app.py