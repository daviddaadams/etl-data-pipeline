# 📚 LEARN.md — ETL Data Pipeline Deep Dive

> A comprehensive learning companion for mastering ETL concepts and data engineering fundamentals.

---

## Table of Contents

1. [Concept Overview](#1-concept-overview)
2. [Key Concepts Deep Dive](#2-key-concepts-deep-dive)
3. [Code Walkthrough](#3-code-walkthrough)
4. [Python & Library Patterns](#4-python--library-patterns)
5. [Interview Questions](#5-interview-questions)
6. [Further Reading](#6-further-reading)

---

## 1. Concept Overview

### What is ETL?

**ETL (Extract, Transform, Load)** is the backbone of data warehousing and analytics. It's how organizations move data from operational systems into analytical systems.

```
Source Systems          ETL Process              Data Warehouse
─────────────          ───────────              ──────────────
  [CRM]     ─────┐
  [ERP]     ────────▶  [Extract]
  [Web]     ─────┘         │
                           ▼
                      [Transform]
                           │
                           ▼
                       [Load]  ──────▶  [Analytics DB]
                                              │
                                              ▼
                                        [Dashboards]
                                        [Reports]
                                        [ML Models]
```

### Why is ETL Critical?

| Problem | ETL Solution |
|---------|--------------|
| Data lives in silos | Centralize into warehouse |
| Inconsistent formats | Standardize during transform |
| Raw data is messy | Clean and validate |
| Can't query across systems | Join in warehouse |
| Historical analysis impossible | Build time-series facts |

### ETL vs ELT

| Aspect | ETL | ELT |
|--------|-----|-----|
| **Transform location** | Before loading (ETL server) | After loading (in warehouse) |
| **Best for** | On-premise, limited warehouse compute | Cloud warehouses (Snowflake, BigQuery) |
| **Data volume** | Smaller datasets | Massive datasets |
| **Flexibility** | Transform logic fixed | Ad-hoc transforms |
| **Example tools** | Informatica, SSIS | dbt, Snowflake, BigQuery |

---

## 2. Key Concepts Deep Dive

### 2.1 Dimensional Modeling (Star Schema)

The star schema is the foundation of analytical databases. It separates **facts** (what happened) from **dimensions** (context about what happened).

#### Fact Tables

Facts contain **measurements** and **foreign keys** to dimensions.

```sql
-- Example: fact_orders
order_sk        -- Surrogate key
customer_sk     -- FK to dim_customer
product_sk      -- FK to dim_product  
date_key        -- FK to dim_date
quantity        -- MEASURE: how many
unit_price      -- MEASURE: price each
total_amount    -- MEASURE: total value
```

**Grain**: The grain is the most atomic level of detail in a fact table. For `fact_orders`, the grain is "one line item per order."

#### Dimension Tables

Dimensions contain **descriptive attributes** for analysis.

```sql
-- Example: dim_customer
customer_sk     -- Surrogate key (warehouse-assigned)
customer_id     -- Natural key (from source system)
name            -- ATTRIBUTE
email           -- ATTRIBUTE
city            -- ATTRIBUTE
segment         -- ATTRIBUTE (for slicing/dicing)
```

**Why surrogate keys?** Natural keys from source systems can:
- Change (email addresses)
- Be reused (employee IDs)
- Be inconsistent across systems

Surrogate keys are stable, warehouse-controlled integers.

### 2.2 Slowly Changing Dimensions (SCD)

When dimension attributes change, how do you handle history?

#### Type 1: Overwrite
Simply update the value. No history preserved.

```sql
-- Before: city = 'New York'
-- After:  city = 'Los Angeles'  (old value lost)
```

**Use when**: History doesn't matter (e.g., fixing typos)

#### Type 2: Add New Row (This Project)
Create a new row for each change. Full history preserved.

```sql
customer_sk | customer_id | city        | valid_from | valid_to   | is_current
1          | 100         | New York    | 2020-01-01 | 2024-06-15 | FALSE
2          | 100         | Los Angeles | 2024-06-15 | 9999-12-31 | TRUE
```

**Use when**: History matters for analysis (customer segments, addresses)

**Implementation pattern**:
```python
def apply_scd_type2(new_df, existing_df):
    # 1. Compute hash of trackable columns
    new_df['hash_key'] = hash(name + email + city + segment)
    
    # 2. Compare hashes to detect changes
    for each customer_id:
        if new_hash != existing_hash:
            # 3. Close old record
            existing[is_current] = False
            existing[valid_to] = now
            
            # 4. Insert new version
            insert(new_row, valid_from=now, is_current=True)
```

#### Type 3: Add New Column
Keep limited history in new columns.

```sql
customer_id | current_city | previous_city
100         | Los Angeles  | New York
```

**Use when**: Only need previous value, not full history

### 2.3 Data Quality Dimensions

Data quality is measured across six dimensions:

| Dimension | Definition | Example Check |
|-----------|------------|---------------|
| **Completeness** | Data is not missing | NULL percentage < 5% |
| **Uniqueness** | No unwanted duplicates | Primary keys are unique |
| **Validity** | Values conform to rules | Email matches regex |
| **Consistency** | Values agree across data | FK exists in dimension |
| **Timeliness** | Data is fresh | Records < 30 days old |
| **Accuracy** | Data is correct | Amount > 0 for orders |

```python
# Example: Multi-dimension validation
validator = DataValidator("orders")
validator.add_check(check_no_nulls('order_id'))           # Completeness
validator.add_check(check_unique(['order_id']))          # Uniqueness
validator.add_check(check_range('amount', min_val=0))    # Validity
validator.add_check(check_referential('customer_id'))    # Consistency
```

### 2.4 Idempotency

An operation is **idempotent** if running it multiple times produces the same result as running it once.

**Why it matters**: ETL jobs fail. Networks drop. You need to safely re-run.

**Pattern 1: TRUNCATE + INSERT**
```sql
TRUNCATE TABLE dim_product;
INSERT INTO dim_product SELECT * FROM staging;
-- Safe to re-run: always same result
```

**Pattern 2: MERGE/UPSERT**
```sql
MERGE INTO dim_product target
USING staging source
ON target.product_id = source.product_id
WHEN MATCHED THEN UPDATE ...
WHEN NOT MATCHED THEN INSERT ...
```

**Pattern 3: Checkpointing**
```python
def process_batch(batch_id):
    if checkpoint_exists(batch_id):
        return  # Already processed
    
    process(batch_id)
    save_checkpoint(batch_id)
```

### 2.5 Full Load vs Incremental Load

| Aspect | Full Load | Incremental Load |
|--------|-----------|------------------|
| **What** | Reload everything | Only new/changed records |
| **When** | Small tables, initial load | Large tables, daily updates |
| **How** | TRUNCATE + INSERT | Use timestamps/CDC |
| **Pros** | Simple, guarantees consistency | Fast, less resource use |
| **Cons** | Slow for large data | Complex change detection |

**Incremental pattern (timestamp-based)**:
```python
last_load_time = get_checkpoint('orders_last_load')

new_orders = query("""
    SELECT * FROM orders 
    WHERE updated_at > :last_load_time
""", last_load_time=last_load_time)

load(new_orders)
set_checkpoint('orders_last_load', now())
```

---

## 3. Code Walkthrough

### 3.1 Extractor Pattern

The extractor uses the **Strategy Pattern** to support multiple data sources:

```python
# Abstract base class defines the interface
class DataExtractor(ABC):
    @abstractmethod
    def extract(self) -> pd.DataFrame:
        pass
    
    @abstractmethod
    def validate_source(self) -> bool:
        pass

# Concrete implementation for CSV
class CSVExtractor(DataExtractor):
    def __init__(self, file_path: Path):
        self.file_path = file_path
        
    def validate_source(self) -> bool:
        # Check file exists and has content
        return self.file_path.exists() and self.file_path.stat().st_size > 0
    
    def extract(self) -> pd.DataFrame:
        if not self.validate_source():
            raise FileNotFoundError(...)
            
        df = pd.read_csv(self.file_path)
        
        # Add metadata for lineage tracking
        df['_extracted_at'] = datetime.now()
        df['_source_file'] = self.file_path.name
        
        return df
```

**Why this design?**
- Easy to add new sources (API, database, etc.)
- Consistent interface for all extractors
- Metadata enables data lineage tracking

### 3.2 Transformation Pipeline

Transformations use **function composition**:

```python
class TransformationPipeline:
    def __init__(self, name: str):
        self.transformations = []
        
    def add(self, func: Callable) -> 'TransformationPipeline':
        """Chain transformations fluently."""
        self.transformations.append(func)
        return self  # Enable chaining
        
    def apply(self, df: pd.DataFrame) -> pd.DataFrame:
        """Apply all transformations in sequence."""
        for transform in self.transformations:
            df = transform(df)
        return df

# Usage: fluent API
pipeline = TransformationPipeline("orders")
pipeline.add(clean_column_names)
       .add(remove_duplicates)
       .add(calculate_totals)
       .add(add_surrogate_key)

result = pipeline.apply(raw_data)
```

**Key pattern**: Each transformation is a **pure function** — takes a DataFrame, returns a new DataFrame, no side effects.

### 3.3 DAG Orchestration

The pipeline implements a simple **Directed Acyclic Graph** (DAG):

```python
class ETLPipeline:
    def __init__(self, name: str):
        self.tasks = {}  # name -> PipelineTask
        
    def add_task(self, task: PipelineTask):
        self.tasks[task.name] = task
        
    def _get_execution_order(self) -> List[str]:
        """Topological sort based on dependencies."""
        # Ensures dependencies run before dependents
        executed = set()
        order = []
        
        def visit(task_name):
            if task_name in executed:
                return
            task = self.tasks[task_name]
            for dep in task.dependencies:
                visit(dep)  # Process deps first
            executed.add(task_name)
            order.append(task_name)
            
        for name in self.tasks:
            visit(name)
        return order
        
    def run(self):
        for task_name in self._get_execution_order():
            task = self.tasks[task_name]
            
            # Skip if dependency failed
            if any(dep_failed for dep in task.dependencies):
                task.status = SKIPPED
                continue
                
            task.execute()
```

**Execution order**:
```
extract → validate → transform → load_dimensions → load_facts → aggregate
```

---

## 4. Python & Library Patterns

### 4.1 Pandas Patterns

**Method chaining** for readable transformations:

```python
df = (
    df
    .pipe(clean_column_names)      # Custom function
    .drop_duplicates(subset=['id'])
    .dropna(subset=['required_col'])
    .assign(                        # Add computed columns
        total=lambda x: x['qty'] * x['price'],
        year=lambda x: x['date'].dt.year
    )
    .query('total > 0')            # Filter
)
```

**`.pipe()` pattern** — pass DataFrame to function:

```python
def add_business_metrics(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()  # Never mutate input!
    df['margin'] = df['price'] - df['cost']
    return df

# Use with pipe
result = df.pipe(add_business_metrics)
```

**Categorical data** for memory efficiency:

```python
# String column with few unique values
df['segment'] = df['segment'].astype('category')
# Memory: 1M rows × 8 bytes → 1M rows × 1 byte + category table
```

### 4.2 Context Managers for Resources

```python
from contextlib import contextmanager

@contextmanager
def database_connection(db_path):
    """Ensure connection is always closed."""
    conn = sqlite3.connect(db_path)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

# Usage
with database_connection('warehouse.db') as conn:
    df.to_sql('table', conn)
# Connection automatically closed, even on error
```

### 4.3 Dataclasses for Configuration

```python
from dataclasses import dataclass, field

@dataclass
class PipelineConfig:
    db_path: Path = Path("database/warehouse.db")
    batch_size: int = 1000
    max_retries: int = 3
    
    # Default factory for mutable defaults
    sources: Dict[str, str] = field(default_factory=dict)
    
    def __post_init__(self):
        """Validation after initialization."""
        self.db_path.parent.mkdir(exist_ok=True)
```

**Why dataclasses?**
- Less boilerplate than regular classes
- Built-in `__init__`, `__repr__`, `__eq__`
- Type hints for IDE support
- `field()` for mutable defaults

### 4.4 Logging Best Practices

```python
import logging

# Module-level logger (not root)
logger = logging.getLogger(__name__)

def process_batch(batch):
    logger.info(f"Processing batch {batch.id}")  # What happened
    logger.debug(f"Batch details: {batch}")       # Detailed (usually off)
    
    try:
        result = transform(batch)
        logger.info(f"Batch {batch.id} complete: {len(result)} rows")
    except Exception as e:
        logger.error(f"Batch {batch.id} failed: {e}")
        logger.debug(traceback.format_exc())      # Full stack trace
        raise
```

**Log levels**:
- `DEBUG`: Detailed diagnostic info
- `INFO`: Normal operation milestones
- `WARNING`: Something unexpected but recoverable
- `ERROR`: Something failed
- `CRITICAL`: System-wide failure

---

## 5. Interview Questions

### Conceptual Questions

**Q1: Explain the difference between a fact table and a dimension table.**

> **Answer**: Fact tables contain quantitative measurements (metrics) and foreign keys to dimensions. They're typically narrow and very long. Dimension tables contain descriptive attributes for analysis context — they're typically wide but shorter. Example: `fact_sales` has `quantity`, `revenue` and links to `dim_product`, `dim_customer`, `dim_date`.

**Q2: What is SCD Type 2 and when would you use it?**

> **Answer**: SCD Type 2 tracks historical changes by creating new rows for each change, with `valid_from`, `valid_to`, and `is_current` columns. Use it when you need to analyze data as it existed at a point in time — e.g., "what segment was this customer in when they made this purchase?"

**Q3: How would you handle late-arriving data in a fact table?**

> **Answer**: Options include: (1) Insert with correct historical date key, then reaggregate affected periods. (2) Use a "late arriving" flag and process in next batch. (3) Design for it with slowly changing fact patterns. Key is ensuring aggregates remain consistent.

**Q4: What makes an ETL pipeline idempotent?**

> **Answer**: An idempotent pipeline produces the same result regardless of how many times it runs. Achieve this through: TRUNCATE + INSERT patterns, MERGE/UPSERT operations, checkpointing with deduplication, and avoiding append-only writes without dedup logic.

### Technical Questions

**Q5: How would you optimize a slow ETL pipeline?**

> **Answer**: (1) Profile to find bottlenecks — is it I/O, CPU, or memory? (2) Parallelize independent tasks. (3) Use incremental loads instead of full loads. (4) Optimize database: indexes, partitioning, bulk inserts. (5) Use appropriate data types. (6) Consider columnar formats (Parquet) for large files.

**Q6: Design a data quality framework for a pipeline.**

> **Answer**: Framework should check six dimensions: completeness (nulls), uniqueness (duplicates), validity (value ranges, formats), consistency (referential integrity), timeliness (freshness), accuracy (business rules). Implement as composable validators that return pass/fail with details. Set thresholds per check. Halt pipeline on critical failures, alert on warnings.

**Q7: How do you handle schema evolution in ETL?**

> **Answer**: (1) Version schemas and track changes. (2) Use schema-on-read for flexibility (data lakes). (3) Implement backwards-compatible changes only (add columns, don't remove). (4) For breaking changes: deprecation period, dual-write during migration. (5) Test pipeline against new schemas before production.

### Scenario Questions

**Q8: Your daily ETL job is taking 8 hours but needs to complete in 4. What do you do?**

> **Answer**: Systematic approach: (1) Profile each stage to find bottleneck. (2) If extraction slow: parallelize sources, use incremental. (3) If transformation slow: optimize pandas operations, consider Spark for larger data. (4) If loading slow: bulk load APIs, partition target tables, disable indexes during load. (5) Consider moving transforms to warehouse (ELT pattern).

**Q9: How would you detect and handle data drift?**

> **Answer**: (1) Monitor data profiles over time — distributions, null rates, cardinality. (2) Set statistical thresholds (e.g., null rate changed by >5%). (3) Implement checks for schema changes. (4) Alert data engineers on anomalies. (5) Have manual review process for significant drift. Tools: Great Expectations, dbt tests, custom monitoring.

**Q10: Design an ETL pipeline for real-time streaming data.**

> **Answer**: Shift from batch to streaming architecture: (1) Use Kafka/Kinesis for ingestion. (2) Stream processing with Flink/Spark Streaming for transforms. (3) Write to OLAP database optimized for real-time (ClickHouse, Druid). (4) Implement exactly-once semantics via checkpointing. (5) Handle late data with watermarks and allowed lateness. Key difference: continuous processing vs. scheduled batches.

---

## 6. Further Reading

### Books

| Book | Why Read It |
|------|-------------|
| **The Data Warehouse Toolkit** (Kimball) | The bible of dimensional modeling |
| **Designing Data-Intensive Applications** (Kleppmann) | Deep dive into data systems |
| **Fundamentals of Data Engineering** (Reis & Housley) | Modern DE practices |

### Online Courses

- **DataCamp: Data Engineering Track** — Hands-on Python/SQL
- **Coursera: Data Warehousing for Business Intelligence** — Academic foundation
- **Udemy: Apache Airflow Bootcamp** — Production orchestration

### Tools to Learn Next

| Tool | Purpose |
|------|---------|
| **Apache Airflow** | Production DAG orchestration |
| **dbt** | Transform layer in warehouse |
| **Great Expectations** | Data quality framework |
| **Apache Spark** | Big data processing |
| **Snowflake/BigQuery** | Cloud data warehouses |

### Communities

- **Data Engineering Subreddit** — r/dataengineering
- **dbt Community Slack** — Active discussions
- **Locally Optimistic** — Data team Slack community

---

## 🎓 Key Takeaways

1. **ETL is foundational** — Every data team needs it, understand it deeply
2. **Dimensional modeling matters** — Star schema enables fast, intuitive queries
3. **Data quality is non-negotiable** — Bad data breaks trust and decisions
4. **Idempotency prevents disasters** — Design for safe re-runs
5. **Start simple, scale when needed** — SQLite → PostgreSQL → Snowflake

---

*Happy learning! The best way to master ETL is to build pipelines. Start small, iterate, and don't be afraid to refactor.*
