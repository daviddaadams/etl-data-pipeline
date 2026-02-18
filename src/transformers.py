"""
Data Transformers
=================
Transform and clean extracted data. Implements transformation patterns
including SCD Type 2 for slowly changing dimensions.
"""

import pandas as pd
import numpy as np
import logging
from typing import Dict, List, Optional, Callable
from datetime import datetime, timedelta
import hashlib

from .config import config

logger = logging.getLogger(__name__)


class TransformationPipeline:
    """
    A pipeline of transformations that can be applied to a DataFrame.
    Supports chaining and composition of transformations.
    """
    
    def __init__(self, name: str):
        self.name = name
        self.transformations: List[Callable] = []
        self.metrics = {
            'rows_in': 0,
            'rows_out': 0,
            'transformations_applied': 0
        }
        
    def add(self, transform_func: Callable) -> 'TransformationPipeline':
        """Add a transformation to the pipeline. Returns self for chaining."""
        self.transformations.append(transform_func)
        return self
    
    def apply(self, df: pd.DataFrame) -> pd.DataFrame:
        """Apply all transformations in sequence."""
        self.metrics['rows_in'] = len(df)
        
        for transform in self.transformations:
            transform_name = transform.__name__
            logger.debug(f"Applying transformation: {transform_name}")
            df = transform(df)
            self.metrics['transformations_applied'] += 1
            
        self.metrics['rows_out'] = len(df)
        return df


# ============================================
# Common Transformation Functions
# ============================================

def clean_column_names(df: pd.DataFrame) -> pd.DataFrame:
    """Standardize column names: lowercase, underscores, no special chars."""
    df = df.copy()
    df.columns = (
        df.columns
        .str.lower()
        .str.strip()
        .str.replace(r'[^\w\s]', '', regex=True)
        .str.replace(r'\s+', '_', regex=True)
    )
    return df


def remove_duplicates(df: pd.DataFrame, subset: Optional[List[str]] = None) -> pd.DataFrame:
    """Remove duplicate rows, keeping the first occurrence."""
    original_count = len(df)
    df = df.drop_duplicates(subset=subset, keep='first')
    removed = original_count - len(df)
    if removed > 0:
        logger.info(f"Removed {removed} duplicate rows")
    return df


def handle_missing_values(df: pd.DataFrame, strategies: Dict[str, str] = None) -> pd.DataFrame:
    """
    Handle missing values with column-specific strategies.
    
    Strategies:
        - 'drop': Remove rows with missing values
        - 'zero': Fill with 0
        - 'mean': Fill with column mean
        - 'median': Fill with column median
        - 'mode': Fill with most frequent value
        - 'forward': Forward fill
        - 'unknown': Fill with 'Unknown' (for strings)
    """
    df = df.copy()
    strategies = strategies or {}
    
    for col, strategy in strategies.items():
        if col not in df.columns:
            continue
            
        if strategy == 'drop':
            df = df.dropna(subset=[col])
        elif strategy == 'zero':
            df[col] = df[col].fillna(0)
        elif strategy == 'mean':
            df[col] = df[col].fillna(df[col].mean())
        elif strategy == 'median':
            df[col] = df[col].fillna(df[col].median())
        elif strategy == 'mode':
            df[col] = df[col].fillna(df[col].mode().iloc[0] if not df[col].mode().empty else None)
        elif strategy == 'forward':
            df[col] = df[col].fillna(method='ffill')
        elif strategy == 'unknown':
            df[col] = df[col].fillna('Unknown')
            
    return df


def cast_data_types(df: pd.DataFrame, type_map: Dict[str, str]) -> pd.DataFrame:
    """
    Cast columns to specified data types.
    
    Type map values: 'int', 'float', 'str', 'datetime', 'bool', 'category'
    """
    df = df.copy()
    
    for col, dtype in type_map.items():
        if col not in df.columns:
            continue
            
        try:
            if dtype == 'datetime':
                df[col] = pd.to_datetime(df[col], errors='coerce')
            elif dtype == 'int':
                df[col] = pd.to_numeric(df[col], errors='coerce').astype('Int64')
            elif dtype == 'float':
                df[col] = pd.to_numeric(df[col], errors='coerce')
            elif dtype == 'bool':
                df[col] = df[col].astype(bool)
            elif dtype == 'category':
                df[col] = df[col].astype('category')
            else:
                df[col] = df[col].astype(str)
        except Exception as e:
            logger.warning(f"Failed to cast {col} to {dtype}: {e}")
            
    return df


def add_surrogate_key(df: pd.DataFrame, key_column: str = 'sk_id') -> pd.DataFrame:
    """Add a surrogate key column."""
    df = df.copy()
    df[key_column] = range(1, len(df) + 1)
    return df


def add_hash_key(df: pd.DataFrame, source_columns: List[str], key_column: str = 'hash_key') -> pd.DataFrame:
    """
    Add a hash key based on specified columns.
    Useful for detecting changes in SCD Type 2.
    """
    df = df.copy()
    
    def compute_hash(row):
        values = '|'.join(str(row[col]) for col in source_columns if col in row.index)
        return hashlib.md5(values.encode()).hexdigest()
    
    df[key_column] = df.apply(compute_hash, axis=1)
    return df


# ============================================
# Domain-Specific Transformers
# ============================================

class OrdersTransformer:
    """Transform orders data for the fact table."""
    
    @staticmethod
    def transform(df: pd.DataFrame) -> pd.DataFrame:
        pipeline = TransformationPipeline("orders")
        pipeline.add(clean_column_names)
        pipeline.add(lambda x: remove_duplicates(x, subset=['order_id']))
        pipeline.add(lambda x: cast_data_types(x, {
            'order_id': 'int',
            'customer_id': 'int',
            'product_id': 'int',
            'quantity': 'int',
            'unit_price': 'float',
            'order_date': 'datetime'
        }))
        pipeline.add(OrdersTransformer._calculate_totals)
        pipeline.add(OrdersTransformer._add_date_dimensions)
        
        return pipeline.apply(df)
    
    @staticmethod
    def _calculate_totals(df: pd.DataFrame) -> pd.DataFrame:
        """Calculate order totals and apply business rules."""
        df = df.copy()
        df['total_amount'] = df['quantity'] * df['unit_price']
        df['total_amount'] = df['total_amount'].round(2)
        
        # Apply discount tiers
        df['discount_pct'] = 0.0
        df.loc[df['total_amount'] >= 500, 'discount_pct'] = 0.05
        df.loc[df['total_amount'] >= 1000, 'discount_pct'] = 0.10
        
        df['final_amount'] = (df['total_amount'] * (1 - df['discount_pct'])).round(2)
        return df
    
    @staticmethod
    def _add_date_dimensions(df: pd.DataFrame) -> pd.DataFrame:
        """Add date dimension keys for the star schema."""
        df = df.copy()
        df['order_year'] = df['order_date'].dt.year
        df['order_month'] = df['order_date'].dt.month
        df['order_day'] = df['order_date'].dt.day
        df['order_quarter'] = df['order_date'].dt.quarter
        df['order_dayofweek'] = df['order_date'].dt.dayofweek
        df['is_weekend'] = df['order_dayofweek'].isin([5, 6])
        return df


class CustomersTransformer:
    """
    Transform customers data with SCD Type 2 support.
    Tracks historical changes to customer attributes.
    """
    
    @staticmethod
    def transform(df: pd.DataFrame, existing_dim: Optional[pd.DataFrame] = None) -> pd.DataFrame:
        pipeline = TransformationPipeline("customers")
        pipeline.add(clean_column_names)
        pipeline.add(lambda x: remove_duplicates(x, subset=['customer_id']))
        pipeline.add(lambda x: handle_missing_values(x, {
            'email': 'unknown',
            'city': 'unknown',
            'country': 'unknown'
        }))
        pipeline.add(CustomersTransformer._standardize_fields)
        pipeline.add(lambda x: add_hash_key(x, ['name', 'email', 'city', 'country', 'segment']))
        
        df = pipeline.apply(df)
        
        # Apply SCD Type 2 if we have existing dimension data
        if existing_dim is not None and len(existing_dim) > 0:
            df = CustomersTransformer._apply_scd_type2(df, existing_dim)
        else:
            # First load - add SCD columns
            df['valid_from'] = datetime.now()
            df['valid_to'] = pd.Timestamp('9999-12-31')
            df['is_current'] = True
            df = add_surrogate_key(df, 'customer_sk')
            
        return df
    
    @staticmethod
    def _standardize_fields(df: pd.DataFrame) -> pd.DataFrame:
        """Standardize customer fields."""
        df = df.copy()
        
        # Standardize names
        if 'name' in df.columns:
            df['name'] = df['name'].str.strip().str.title()
            
        # Standardize email
        if 'email' in df.columns:
            df['email'] = df['email'].str.lower().str.strip()
            
        # Standardize segment
        if 'segment' in df.columns:
            df['segment'] = df['segment'].str.upper().str.strip()
            
        return df
    
    @staticmethod
    def _apply_scd_type2(new_df: pd.DataFrame, existing_df: pd.DataFrame) -> pd.DataFrame:
        """
        Apply SCD Type 2 logic to track historical changes.
        
        - New records: Add with is_current=True
        - Changed records: Close old record, add new version
        - Unchanged records: Keep as-is
        """
        now = datetime.now()
        result_records = []
        
        existing_current = existing_df[existing_df['is_current'] == True].copy()
        existing_hash_map = dict(zip(existing_current['customer_id'], existing_current['hash_key']))
        max_sk = existing_df['customer_sk'].max() if 'customer_sk' in existing_df.columns else 0
        
        for _, new_row in new_df.iterrows():
            cust_id = new_row['customer_id']
            new_hash = new_row['hash_key']
            
            if cust_id in existing_hash_map:
                old_hash = existing_hash_map[cust_id]
                
                if old_hash != new_hash:
                    # Record changed - close old, add new
                    # Update existing record
                    existing_df.loc[
                        (existing_df['customer_id'] == cust_id) & (existing_df['is_current'] == True),
                        ['valid_to', 'is_current']
                    ] = [now, False]
                    
                    # Add new version
                    max_sk += 1
                    new_record = new_row.to_dict()
                    new_record['customer_sk'] = max_sk
                    new_record['valid_from'] = now
                    new_record['valid_to'] = pd.Timestamp('9999-12-31')
                    new_record['is_current'] = True
                    result_records.append(new_record)
            else:
                # New customer
                max_sk += 1
                new_record = new_row.to_dict()
                new_record['customer_sk'] = max_sk
                new_record['valid_from'] = now
                new_record['valid_to'] = pd.Timestamp('9999-12-31')
                new_record['is_current'] = True
                result_records.append(new_record)
        
        # Combine existing with new/changed records
        if result_records:
            new_records_df = pd.DataFrame(result_records)
            result = pd.concat([existing_df, new_records_df], ignore_index=True)
        else:
            result = existing_df
            
        return result


class ProductsTransformer:
    """Transform products data for the dimension table."""
    
    @staticmethod
    def transform(df: pd.DataFrame) -> pd.DataFrame:
        pipeline = TransformationPipeline("products")
        pipeline.add(clean_column_names)
        pipeline.add(lambda x: remove_duplicates(x, subset=['product_id']))
        pipeline.add(lambda x: cast_data_types(x, {
            'product_id': 'int',
            'price': 'float',
            'cost': 'float'
        }))
        pipeline.add(ProductsTransformer._calculate_margins)
        pipeline.add(ProductsTransformer._categorize_price_tier)
        pipeline.add(lambda x: add_surrogate_key(x, 'product_sk'))
        
        return pipeline.apply(df)
    
    @staticmethod
    def _calculate_margins(df: pd.DataFrame) -> pd.DataFrame:
        """Calculate profit margins."""
        df = df.copy()
        df['margin'] = df['price'] - df['cost']
        df['margin_pct'] = ((df['margin'] / df['price']) * 100).round(2)
        return df
    
    @staticmethod
    def _categorize_price_tier(df: pd.DataFrame) -> pd.DataFrame:
        """Categorize products by price tier."""
        df = df.copy()
        df['price_tier'] = pd.cut(
            df['price'],
            bins=[0, 25, 50, 100, 500, float('inf')],
            labels=['Budget', 'Economy', 'Standard', 'Premium', 'Luxury']
        )
        return df


class InventoryTransformer:
    """Transform inventory data."""
    
    @staticmethod
    def transform(df: pd.DataFrame) -> pd.DataFrame:
        pipeline = TransformationPipeline("inventory")
        pipeline.add(clean_column_names)
        pipeline.add(lambda x: cast_data_types(x, {
            'product_id': 'int',
            'quantity_on_hand': 'int',
            'reorder_point': 'int',
            'last_updated': 'datetime'
        }))
        pipeline.add(InventoryTransformer._add_stock_status)
        
        return pipeline.apply(df)
    
    @staticmethod
    def _add_stock_status(df: pd.DataFrame) -> pd.DataFrame:
        """Add stock status flags."""
        df = df.copy()
        df['is_low_stock'] = df['quantity_on_hand'] <= df['reorder_point']
        df['is_out_of_stock'] = df['quantity_on_hand'] == 0
        df['stock_status'] = 'In Stock'
        df.loc[df['is_low_stock'], 'stock_status'] = 'Low Stock'
        df.loc[df['is_out_of_stock'], 'stock_status'] = 'Out of Stock'
        return df
