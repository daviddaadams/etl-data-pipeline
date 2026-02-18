# 🔄 ETL Data Pipeline

**Professional-grade ETL pipeline for e-commerce analytics, demonstrating production data engineering patterns.**

[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

---

## 🎯 Overview

This project implements a complete **Extract-Transform-Load (ETL)** pipeline that processes e-commerce data from multiple sources into an analytics-ready data warehouse. It demonstrates professional data engineering practices including:

- **Star Schema Design** — Optimized dimensional modeling for analytics
- **SCD Type 2** — Historical tracking for slowly changing dimensions
- **Data Quality Framework** — Comprehensive validation across 6 quality dimensions
- **DAG Orchestration** — Dependency-aware task execution with retry logic
- **Idempotent Operations** — Safe to re-run without side effects

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         ETL PIPELINE                                │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐     │
│  │  EXTRACT │ ─▶ │ VALIDATE │ ─▶ │TRANSFORM │ ─▶ │   LOAD   │     │
│  └──────────┘    └──────────┘    └──────────┘    └──────────┘     │
│       │                                               │            │
│       ▼                                               ▼            │
│  ┌─────────────────────┐                    ┌─────────────────┐   │
│  │   DATA SOURCES      │                    │  DATA WAREHOUSE │   │
│  ├─────────────────────┤                    ├─────────────────┤   │
│  │ • orders.csv        │                    │ • dim_customer  │   │
│  │ • customers.csv     │                    │ • dim_product   │   │
│  │ • products.csv      │                    │ • dim_date      │   │
│  │ • inventory.csv     │                    │ • fact_orders   │   │
│  └─────────────────────┘                    │ • fact_daily    │   │
│                                             └─────────────────┘   │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Star Schema

```
                    ┌─────────────┐
                    │  dim_date   │
                    ├─────────────┤
                    │ date_key PK │
                    │ full_date   │
                    │ year        │
                    │ quarter     │
                    │ month       │
                    │ day_of_week │
                    │ is_weekend  │
                    └──────┬──────┘
                           │
┌─────────────┐    ┌───────┴───────┐    ┌─────────────┐
│dim_customer │    │  fact_orders  │    │ dim_product │
├─────────────┤    ├───────────────┤    ├─────────────┤
│customer_sk  │◀───│customer_sk FK │───▶│product_sk   │
│customer_id  │    │product_sk  FK │    │product_id   │
│name         │    │date_key    FK │    │name         │
│email        │    │quantity       │    │category     │
│city         │    │unit_price     │    │price        │
│segment      │    │total_amount   │    │margin_pct   │
│valid_from   │    │discount_pct   │    │price_tier   │
│valid_to     │    │final_amount   │    └─────────────┘
│is_current   │    └───────────────┘
└─────────────┘
```

## 🚀 Quick Start

### 1. Clone & Setup

```bash
git clone https://github.com/daviddaadams/etl-data-pipeline.git
cd etl-data-pipeline

# Create virtual environment
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### 2. Generate Sample Data

```bash
python -m src.generate_data
```

This creates ~10,000 realistic e-commerce transactions across 1,000 customers and 200 products.

### 3. Run the Pipeline

```bash
python -m src.pipeline
```

### 4. View Results

```bash
# Check the SQLite database
sqlite3 database/warehouse.db "SELECT COUNT(*) FROM fact_orders;"

# View pipeline summary
cat results/pipeline_summary.json
```

## 📁 Project Structure

```
etl-data-pipeline/
├── src/
│   ├── __init__.py
│   ├── config.py          # Configuration management
│   ├── extractors.py      # Data source connectors
│   ├── transformers.py    # Transformation logic + SCD Type 2
│   ├── validators.py      # Data quality framework
│   ├── loaders.py         # Database loading (star schema)
│   ├── pipeline.py        # DAG orchestration
│   └── generate_data.py   # Sample data generator
├── data/
│   ├── raw/               # Source CSV files
│   └── processed/         # Intermediate files + checkpoints
├── database/
│   └── warehouse.db       # SQLite data warehouse
├── logs/                  # Pipeline execution logs
├── tests/
│   └── test_transformers.py
├── results/
│   └── pipeline_summary.json
├── requirements.txt
├── README.md
└── LEARN.md               # Educational companion guide
```

## ✨ Key Features

### 🔍 Data Quality Framework

The pipeline validates data across six quality dimensions:

| Dimension | Checks |
|-----------|--------|
| **Completeness** | No nulls in required fields, all columns present |
| **Uniqueness** | No duplicate primary keys |
| **Validity** | Values within valid ranges, regex patterns |
| **Consistency** | Referential integrity, cross-field rules |
| **Timeliness** | Data freshness checks |
| **Accuracy** | Business rule validation |

### 🕐 SCD Type 2 Implementation

Customer dimension tracks historical changes:

```python
# When customer data changes:
# 1. Close the current record (valid_to = now, is_current = False)
# 2. Insert new record (valid_from = now, is_current = True)
# 3. Hash key detects changes in tracked attributes
```

### 🔄 Retry Logic & Checkpointing

```python
# Tasks automatically retry on failure
PipelineTask("transform", task_transform, max_retries=3, retry_delay=5)

# Checkpoints enable resumable runs
checkpoint_path = "data/processed/.checkpoints"
```

## 📊 Sample Output

```
============================================================
Starting Pipeline: ecommerce_etl
============================================================
Execution order: extract → validate → transform → load_dimensions → load_facts → aggregate

────────────────────────────────────
Task: extract
────────────────────────────────────
✓ Extracted 10050 orders
✓ Extracted 1000 customers
✓ Extracted 200 products
✓ Extracted 200 inventory records

────────────────────────────────────
Task: validate
────────────────────────────────────
✓ null_check_order_id: 0.00% null values
✓ unique_check_order_id: 0.50% duplicates (threshold: 1.0%)
✓ required_columns: All required columns present
...

============================================================
Pipeline Complete: SUCCESS
Duration: 12.34s
Tasks: 7/7 succeeded
Total rows processed: 14,892
============================================================
```

## 🧪 Testing

```bash
# Run all tests
pytest tests/ -v

# Run with coverage
pytest tests/ --cov=src --cov-report=html
```

## 📈 Extending the Pipeline

### Add a New Data Source

```python
# 1. Add to config.py
sources = {
    "returns": "returns.csv",  # Add new source
}

# 2. Create transformer in transformers.py
class ReturnsTransformer:
    @staticmethod
    def transform(df): ...

# 3. Add to pipeline.py task definitions
```

### Add a New Validation Rule

```python
from src.validators import DataValidator, check_range

validator = DataValidator("my_data")
validator.add_check(check_range('amount', min_val=0, max_val=10000))
```

## 🛠️ Production Considerations

For production deployment, consider:

- **Apache Airflow** — Replace simple DAG with Airflow for scheduling, monitoring, alerts
- **PostgreSQL/Snowflake** — Replace SQLite with production data warehouse
- **dbt** — Use dbt for transformation layer and documentation
- **Great Expectations** — More robust data quality framework
- **Docker** — Containerize for consistent deployments

## 📚 Learn More

See **[LEARN.md](LEARN.md)** for:
- Deep dive into ETL concepts
- Code walkthroughs with line-by-line explanations
- Data engineering interview questions
- Recommended resources

## 📄 License

MIT License - feel free to use for learning and commercial projects.

---

**Built with ❤️ for the data engineering community**

*Questions? Open an issue or reach out!*
