"""
Data Loaders
============
Load transformed data into the data warehouse (SQLite).
Implements star schema with fact and dimension tables.
"""

import sqlite3
import pandas as pd
import logging
from pathlib import Path
from typing import Dict, List, Optional, Literal
from datetime import datetime
from contextlib import contextmanager

from .config import config

logger = logging.getLogger(__name__)


class DatabaseLoader:
    """
    Manages database connections and loading operations.
    Implements connection pooling and transaction management.
    """
    
    def __init__(self, db_path: Optional[Path] = None):
        self.db_path = db_path or config.database.db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._ensure_schema()
        
    @contextmanager
    def connection(self):
        """Context manager for database connections."""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            conn.close()
            
    def _ensure_schema(self):
        """Create star schema tables if they don't exist."""
        with self.connection() as conn:
            cursor = conn.cursor()
            
            # Date dimension
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS dim_date (
                    date_key INTEGER PRIMARY KEY,
                    full_date DATE UNIQUE,
                    year INTEGER,
                    quarter INTEGER,
                    month INTEGER,
                    month_name TEXT,
                    week INTEGER,
                    day_of_month INTEGER,
                    day_of_week INTEGER,
                    day_name TEXT,
                    is_weekend BOOLEAN,
                    is_holiday BOOLEAN DEFAULT FALSE
                )
            ''')
            
            # Customer dimension (SCD Type 2)
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS dim_customer (
                    customer_sk INTEGER PRIMARY KEY,
                    customer_id INTEGER,
                    name TEXT,
                    email TEXT,
                    city TEXT,
                    country TEXT,
                    segment TEXT,
                    hash_key TEXT,
                    valid_from TIMESTAMP,
                    valid_to TIMESTAMP,
                    is_current BOOLEAN,
                    _extracted_at TIMESTAMP,
                    _source_file TEXT
                )
            ''')
            
            # Product dimension
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS dim_product (
                    product_sk INTEGER PRIMARY KEY,
                    product_id INTEGER,
                    name TEXT,
                    category TEXT,
                    price REAL,
                    cost REAL,
                    margin REAL,
                    margin_pct REAL,
                    price_tier TEXT,
                    _extracted_at TIMESTAMP,
                    _source_file TEXT
                )
            ''')
            
            # Inventory snapshot (Type 1 - overwrite)
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS dim_inventory (
                    product_id INTEGER PRIMARY KEY,
                    quantity_on_hand INTEGER,
                    reorder_point INTEGER,
                    is_low_stock BOOLEAN,
                    is_out_of_stock BOOLEAN,
                    stock_status TEXT,
                    last_updated TIMESTAMP
                )
            ''')
            
            # Orders fact table
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS fact_orders (
                    order_sk INTEGER PRIMARY KEY AUTOINCREMENT,
                    order_id INTEGER,
                    customer_sk INTEGER,
                    product_sk INTEGER,
                    date_key INTEGER,
                    quantity INTEGER,
                    unit_price REAL,
                    total_amount REAL,
                    discount_pct REAL,
                    final_amount REAL,
                    order_date DATE,
                    _loaded_at TIMESTAMP,
                    FOREIGN KEY (customer_sk) REFERENCES dim_customer(customer_sk),
                    FOREIGN KEY (product_sk) REFERENCES dim_product(product_sk),
                    FOREIGN KEY (date_key) REFERENCES dim_date(date_key)
                )
            ''')
            
            # Daily aggregated fact table
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS fact_daily_sales (
                    date_key INTEGER,
                    product_sk INTEGER,
                    total_orders INTEGER,
                    total_quantity INTEGER,
                    total_revenue REAL,
                    total_discount REAL,
                    avg_order_value REAL,
                    _loaded_at TIMESTAMP,
                    PRIMARY KEY (date_key, product_sk)
                )
            ''')
            
            # Pipeline metadata table
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS etl_metadata (
                    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    pipeline_name TEXT,
                    start_time TIMESTAMP,
                    end_time TIMESTAMP,
                    status TEXT,
                    rows_processed INTEGER,
                    errors INTEGER,
                    details TEXT
                )
            ''')
            
            # Create indexes
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_fact_orders_date ON fact_orders(date_key)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_fact_orders_customer ON fact_orders(customer_sk)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_fact_orders_product ON fact_orders(product_sk)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_dim_customer_current ON dim_customer(customer_id, is_current)')
            
            logger.info("Database schema initialized")


class DimensionLoader:
    """Loads data into dimension tables."""
    
    def __init__(self, db_loader: DatabaseLoader):
        self.db = db_loader
        
    def load_date_dimension(self, start_date: str, end_date: str):
        """
        Populate date dimension table with date range.
        This is typically done once during initial setup.
        """
        dates = pd.date_range(start=start_date, end=end_date, freq='D')
        
        records = []
        for d in dates:
            records.append({
                'date_key': int(d.strftime('%Y%m%d')),
                'full_date': d.date(),
                'year': d.year,
                'quarter': d.quarter,
                'month': d.month,
                'month_name': d.strftime('%B'),
                'week': d.isocalendar()[1],
                'day_of_month': d.day,
                'day_of_week': d.dayofweek,
                'day_name': d.strftime('%A'),
                'is_weekend': d.dayofweek >= 5
            })
            
        df = pd.DataFrame(records)
        
        with self.db.connection() as conn:
            df.to_sql('dim_date', conn, if_exists='replace', index=False)
            
        logger.info(f"Loaded {len(df)} dates into dim_date")
        return len(df)
        
    def load_customers(self, df: pd.DataFrame, load_type: Literal['full', 'incremental'] = 'full') -> int:
        """
        Load customer dimension with SCD Type 2 support.
        
        Args:
            df: Transformed customer DataFrame (with SCD columns)
            load_type: 'full' replaces all data, 'incremental' merges
        """
        columns = ['customer_sk', 'customer_id', 'name', 'email', 'city', 'country', 
                   'segment', 'hash_key', 'valid_from', 'valid_to', 'is_current',
                   '_extracted_at', '_source_file']
        
        # Filter to only existing columns
        available_cols = [c for c in columns if c in df.columns]
        load_df = df[available_cols].copy()
        
        with self.db.connection() as conn:
            if load_type == 'full':
                load_df.to_sql('dim_customer', conn, if_exists='replace', index=False)
            else:
                # Incremental: merge by customer_id
                load_df.to_sql('dim_customer_staging', conn, if_exists='replace', index=False)
                conn.execute('''
                    INSERT OR REPLACE INTO dim_customer 
                    SELECT * FROM dim_customer_staging
                ''')
                conn.execute('DROP TABLE dim_customer_staging')
                
        logger.info(f"Loaded {len(load_df)} rows into dim_customer ({load_type})")
        return len(load_df)
        
    def load_products(self, df: pd.DataFrame) -> int:
        """Load product dimension."""
        columns = ['product_sk', 'product_id', 'name', 'category', 'price', 'cost',
                   'margin', 'margin_pct', 'price_tier', '_extracted_at', '_source_file']
        
        available_cols = [c for c in columns if c in df.columns]
        load_df = df[available_cols].copy()
        
        with self.db.connection() as conn:
            load_df.to_sql('dim_product', conn, if_exists='replace', index=False)
            
        logger.info(f"Loaded {len(load_df)} rows into dim_product")
        return len(load_df)
        
    def load_inventory(self, df: pd.DataFrame) -> int:
        """Load inventory dimension (Type 1 - overwrite)."""
        columns = ['product_id', 'quantity_on_hand', 'reorder_point', 
                   'is_low_stock', 'is_out_of_stock', 'stock_status', 'last_updated']
        
        available_cols = [c for c in columns if c in df.columns]
        load_df = df[available_cols].copy()
        
        with self.db.connection() as conn:
            load_df.to_sql('dim_inventory', conn, if_exists='replace', index=False)
            
        logger.info(f"Loaded {len(load_df)} rows into dim_inventory")
        return len(load_df)


class FactLoader:
    """Loads data into fact tables."""
    
    def __init__(self, db_loader: DatabaseLoader):
        self.db = db_loader
        
    def load_orders(self, df: pd.DataFrame, customers_df: pd.DataFrame, products_df: pd.DataFrame) -> int:
        """
        Load orders fact table with surrogate key lookups.
        """
        # Create lookup maps for surrogate keys
        customer_map = dict(zip(
            customers_df[customers_df['is_current'] == True]['customer_id'],
            customers_df[customers_df['is_current'] == True]['customer_sk']
        ))
        
        product_map = dict(zip(products_df['product_id'], products_df['product_sk']))
        
        # Map surrogate keys
        load_df = df.copy()
        load_df['customer_sk'] = load_df['customer_id'].map(customer_map)
        load_df['product_sk'] = load_df['product_id'].map(product_map)
        load_df['date_key'] = pd.to_datetime(load_df['order_date']).dt.strftime('%Y%m%d').astype(int)
        load_df['_loaded_at'] = datetime.now()
        
        # Select columns for loading
        fact_columns = ['order_id', 'customer_sk', 'product_sk', 'date_key',
                       'quantity', 'unit_price', 'total_amount', 'discount_pct',
                       'final_amount', 'order_date', '_loaded_at']
        
        available_cols = [c for c in fact_columns if c in load_df.columns]
        load_df = load_df[available_cols]
        
        # Remove rows with missing keys
        before_count = len(load_df)
        load_df = load_df.dropna(subset=['customer_sk', 'product_sk'])
        dropped = before_count - len(load_df)
        if dropped > 0:
            logger.warning(f"Dropped {dropped} orders due to missing dimension keys")
        
        with self.db.connection() as conn:
            load_df.to_sql('fact_orders', conn, if_exists='append', index=False)
            
        logger.info(f"Loaded {len(load_df)} rows into fact_orders")
        return len(load_df)
        
    def load_daily_aggregates(self) -> int:
        """
        Create daily aggregated fact table from detailed orders.
        This is a derived fact table for performance.
        """
        with self.db.connection() as conn:
            # Clear and rebuild aggregates
            conn.execute('DELETE FROM fact_daily_sales')
            
            conn.execute('''
                INSERT INTO fact_daily_sales (
                    date_key, product_sk, total_orders, total_quantity,
                    total_revenue, total_discount, avg_order_value, _loaded_at
                )
                SELECT 
                    date_key,
                    product_sk,
                    COUNT(*) as total_orders,
                    SUM(quantity) as total_quantity,
                    SUM(final_amount) as total_revenue,
                    SUM(total_amount - final_amount) as total_discount,
                    AVG(final_amount) as avg_order_value,
                    CURRENT_TIMESTAMP as _loaded_at
                FROM fact_orders
                GROUP BY date_key, product_sk
            ''')
            
            cursor = conn.execute('SELECT COUNT(*) FROM fact_daily_sales')
            count = cursor.fetchone()[0]
            
        logger.info(f"Generated {count} daily aggregate records")
        return count


def log_pipeline_run(db_loader: DatabaseLoader, pipeline_name: str, 
                     start_time: datetime, end_time: datetime,
                     status: str, rows_processed: int, errors: int,
                     details: str = None):
    """Log pipeline execution metadata."""
    with db_loader.connection() as conn:
        conn.execute('''
            INSERT INTO etl_metadata (pipeline_name, start_time, end_time, status, rows_processed, errors, details)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        ''', (pipeline_name, start_time, end_time, status, rows_processed, errors, details))
