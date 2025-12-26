# Apache Airflow Big Data Pipeline

A complete Big Data pipeline orchestrated with Apache Airflow, demonstrating data flow from ingestion to analytics.

##  Overview

This project implements a full Big Data pipeline:

**Sources → Ingestion → Data Lake → Processing → Lakehouse → Analytics**

##  Project Structure

```
airflow-bigdata-pipeline/
├── docker-compose.yml
├── dags/
│   └── bigdata_pipeline.py
└── data/
    ├── raw/            # Data Lake (raw data)
    ├── processed/      # Intermediate zone
    └── curated/        # Data Lakehouse (ready for analytics)
```


##  Quick Start

### 1. Initialize Airflow (First time only)

```bash
# Initialize database
docker-compose run airflow-webserver airflow db init

# Create admin user
docker-compose run airflow-webserver airflow users create \
  --username airflow \
  --password airflow \
  --firstname Airflow \
  --lastname Admin \
  --role Admin \
  --email admin@airflow.local
```

### 2. Start Services

```bash
docker-compose up -d
```

### 3. Access Airflow UI

Open: **http://localhost:8080**

- Username: `airflow`
- Password: `airflow`

![alt text](image.png)

## Pipeline Tasks

The DAG `bigdata_pipeline_complete` includes 5 sequential tasks:

1. **ingest** - Ingest raw data into Data Lake
2. **validate** - Validate data integrity
3. **transform** - Process and clean data (Big Data processing simulation)
4. **load_lakehouse** - Load curated data into Lakehouse
5. **analytics** - Prepare data for BI/ML

![alt text](image-1.png)

## Pipeline Flow

```python
ingest → validate → transform → load_lakehouse → analytics
```

Each task creates files in different zones:
- `data/raw/sales.csv` - Raw data
- `data/processed/sales_clean.csv` - Processed data
- `data/curated/sales_curated.csv` - Curated data (ready for analysis)

## Docker Services

![alt text](image-2.png)

Running services:
- **airflow-bigdata-pipeline** - Main orchestrator
- **postgres-1** - Metadata database
- **airflow-webserver-1** - Web UI (port 8080)
- **airflow-scheduler-1** - Task scheduler

## DAG Implementation

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

# Define paths
RAW = "/opt/airflow/data/raw"
PROCESSED = "/opt/airflow/data/processed"
CURATED = "/opt/airflow/data/curated"

# Create DAG
with DAG(
    dag_id="bigdata_pipeline_complete",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False
) as dag:
    
    t1 = PythonOperator(task_id="ingest", python_callable=ingest_data)
    t2 = PythonOperator(task_id="validate", python_callable=validate_data)
    t3 = PythonOperator(task_id="transform", python_callable=transform_data)
    t4 = PythonOperator(task_id="load_lakehouse", python_callable=load_lakehouse)
    t5 = PythonOperator(task_id="analytics", python_callable=analytics)
    
    t1 >> t2 >> t3 >> t4 >> t5
```

## Task Status Colors

- 🟢 **Green** - Success
- 🔴 **Red** - Failed
- 🟡 **Yellow** - Running
- ⚪ **Gray** - Not executed

## How to Use

1. **Activate the DAG** - Toggle ON in the Airflow UI
2. **Trigger manually** - Click "Trigger DAG" button
3. **Monitor execution** - View progress in Graph view
4. **Check logs** - Click on any task to see detailed logs
5. **Verify results** - Check files in `data/` folders

## Tech Stack

- **Apache Airflow 2.8.1** - Workflow orchestration
- **PostgreSQL 13** - Metadata storage
- **Docker & Docker Compose** - Containerization
- **Python** - Task implementation

## Key Concepts

### Data Lake vs Data Lakehouse

- **Data Lake (raw/)**: Stores raw, unprocessed data
- **Data Lakehouse (curated/)**: Stores cleaned, validated data ready for analytics

### Orchestration Benefits

- ✅ Automated scheduling (@daily)
- ✅ Task dependencies management
- ✅ Error handling and retry logic
- ✅ Execution history and monitoring
- ✅ Visual pipeline representation

## 🔧 Troubleshooting

**If a task fails:**
1. Click on the failed task
2. View logs for error details
3. Click "Clear" to reset
4. Re-run the specific task

**Stop services:**
```bash
docker-compose down
```

**Restart services:**
```bash
docker-compose restart
```

## Next Steps

For production environments, consider:
- Real data connectors (APIs, databases, S3, HDFS)
- Apache Spark for large-scale processing
- Delta Lake or Apache Iceberg for Lakehouse
- Distributed executors (Celery, Kubernetes)
- Monitoring and alerting (email, Slack)
- Data quality checks (Great Expectations)
