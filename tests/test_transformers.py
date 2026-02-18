"""
Unit Tests for Transformers
===========================
Test transformation logic for data quality and correctness.
"""

import pytest
import pandas as pd
import numpy as np
from datetime import datetime
import sys
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.transformers import (
    clean_column_names, remove_duplicates, handle_missing_values,
    cast_data_types, add_surrogate_key, add_hash_key,
    OrdersTransformer, CustomersTransformer, ProductsTransformer
)


class TestCommonTransformations:
    """Test common transformation functions."""
    
    def test_clean_column_names(self):
        """Test column name standardization."""
        df = pd.DataFrame({
            'First Name': [1],
            'Last  Name': [2],
            'EMAIL-Address': [3],
            '  spaces  ': [4]
        })
        
        result = clean_column_names(df)
        
        assert 'first_name' in result.columns
        assert 'last_name' in result.columns
        assert 'emailaddress' in result.columns
        assert 'spaces' in result.columns
        
    def test_remove_duplicates_all_columns(self):
        """Test duplicate removal across all columns."""
        df = pd.DataFrame({
            'a': [1, 1, 2, 3],
            'b': ['x', 'x', 'y', 'z']
        })
        
        result = remove_duplicates(df)
        
        assert len(result) == 3
        
    def test_remove_duplicates_subset(self):
        """Test duplicate removal on specific columns."""
        df = pd.DataFrame({
            'id': [1, 1, 2],
            'value': ['a', 'b', 'c']
        })
        
        result = remove_duplicates(df, subset=['id'])
        
        assert len(result) == 2
        assert result.iloc[0]['value'] == 'a'  # Keeps first
        
    def test_handle_missing_values_zero(self):
        """Test filling missing values with zero."""
        df = pd.DataFrame({'a': [1, None, 3]})
        
        result = handle_missing_values(df, {'a': 'zero'})
        
        assert result['a'].tolist() == [1, 0, 3]
        
    def test_handle_missing_values_mean(self):
        """Test filling missing values with mean."""
        df = pd.DataFrame({'a': [1.0, None, 3.0]})
        
        result = handle_missing_values(df, {'a': 'mean'})
        
        assert result['a'].tolist() == [1.0, 2.0, 3.0]
        
    def test_handle_missing_values_unknown(self):
        """Test filling missing values with 'Unknown'."""
        df = pd.DataFrame({'name': ['Alice', None, 'Bob']})
        
        result = handle_missing_values(df, {'name': 'unknown'})
        
        assert result['name'].tolist() == ['Alice', 'Unknown', 'Bob']
        
    def test_cast_data_types_int(self):
        """Test casting to integer."""
        df = pd.DataFrame({'a': ['1', '2', '3']})
        
        result = cast_data_types(df, {'a': 'int'})
        
        assert result['a'].dtype == 'Int64'
        
    def test_cast_data_types_datetime(self):
        """Test casting to datetime."""
        df = pd.DataFrame({'date': ['2024-01-01', '2024-01-02']})
        
        result = cast_data_types(df, {'date': 'datetime'})
        
        assert pd.api.types.is_datetime64_any_dtype(result['date'])
        
    def test_add_surrogate_key(self):
        """Test surrogate key generation."""
        df = pd.DataFrame({'a': ['x', 'y', 'z']})
        
        result = add_surrogate_key(df, 'sk')
        
        assert 'sk' in result.columns
        assert result['sk'].tolist() == [1, 2, 3]
        
    def test_add_hash_key(self):
        """Test hash key generation."""
        df = pd.DataFrame({
            'a': ['x', 'y', 'x'],
            'b': [1, 2, 1]
        })
        
        result = add_hash_key(df, ['a', 'b'], 'hash')
        
        assert 'hash' in result.columns
        # Same values should produce same hash
        assert result.iloc[0]['hash'] == result.iloc[2]['hash']
        # Different values should produce different hash
        assert result.iloc[0]['hash'] != result.iloc[1]['hash']


class TestOrdersTransformer:
    """Test orders transformation logic."""
    
    @pytest.fixture
    def sample_orders(self):
        return pd.DataFrame({
            'order_id': [1, 2, 3],
            'customer_id': [100, 101, 100],
            'product_id': [10, 11, 12],
            'quantity': [2, 1, 5],
            'unit_price': [25.0, 100.0, 50.0],
            'order_date': ['2024-01-15', '2024-01-16', '2024-01-17']
        })
        
    def test_transform_calculates_totals(self, sample_orders):
        """Test that totals are calculated correctly."""
        result = OrdersTransformer.transform(sample_orders)
        
        assert 'total_amount' in result.columns
        assert result.iloc[0]['total_amount'] == 50.0  # 2 * 25
        assert result.iloc[1]['total_amount'] == 100.0  # 1 * 100
        assert result.iloc[2]['total_amount'] == 250.0  # 5 * 50
        
    def test_transform_applies_discounts(self, sample_orders):
        """Test discount tier application."""
        # Modify to trigger discounts
        orders = sample_orders.copy()
        orders.loc[2, 'quantity'] = 20  # Total = 1000
        
        result = OrdersTransformer.transform(orders)
        
        # Order 3 should have 10% discount (total >= 1000)
        assert result.iloc[2]['discount_pct'] == 0.10
        
    def test_transform_adds_date_dimensions(self, sample_orders):
        """Test date dimension extraction."""
        result = OrdersTransformer.transform(sample_orders)
        
        assert 'order_year' in result.columns
        assert 'order_month' in result.columns
        assert 'order_quarter' in result.columns
        assert 'is_weekend' in result.columns
        
        assert result.iloc[0]['order_year'] == 2024
        assert result.iloc[0]['order_month'] == 1


class TestCustomersTransformer:
    """Test customer transformation logic."""
    
    @pytest.fixture
    def sample_customers(self):
        return pd.DataFrame({
            'customer_id': [1, 2, 3],
            'name': ['john doe', 'JANE SMITH', 'Bob Wilson'],
            'email': ['JOHN@EXAMPLE.COM', 'jane@test.org', None],
            'city': ['New York', 'Los Angeles', 'Chicago'],
            'country': ['USA', 'USA', 'USA'],
            'segment': ['consumer', 'CORPORATE', 'Home Office']
        })
        
    def test_transform_standardizes_names(self, sample_customers):
        """Test name standardization."""
        result = CustomersTransformer.transform(sample_customers)
        
        assert result.iloc[0]['name'] == 'John Doe'
        assert result.iloc[1]['name'] == 'Jane Smith'
        
    def test_transform_standardizes_emails(self, sample_customers):
        """Test email standardization."""
        result = CustomersTransformer.transform(sample_customers)
        
        assert result.iloc[0]['email'] == 'john@example.com'
        
    def test_transform_handles_missing_email(self, sample_customers):
        """Test missing email handling."""
        result = CustomersTransformer.transform(sample_customers)
        
        assert result.iloc[2]['email'] == 'Unknown'
        
    def test_transform_adds_scd_columns(self, sample_customers):
        """Test SCD Type 2 columns are added."""
        result = CustomersTransformer.transform(sample_customers)
        
        assert 'valid_from' in result.columns
        assert 'valid_to' in result.columns
        assert 'is_current' in result.columns
        assert 'hash_key' in result.columns
        
        # All records should be current on first load
        assert all(result['is_current'] == True)


class TestProductsTransformer:
    """Test product transformation logic."""
    
    @pytest.fixture
    def sample_products(self):
        return pd.DataFrame({
            'product_id': [1, 2, 3],
            'name': ['Widget A', 'Gadget B', 'Device C'],
            'category': ['Electronics', 'Electronics', 'Furniture'],
            'price': [29.99, 149.99, 599.99],
            'cost': [15.00, 75.00, 300.00]
        })
        
    def test_transform_calculates_margins(self, sample_products):
        """Test margin calculations."""
        result = ProductsTransformer.transform(sample_products)
        
        assert 'margin' in result.columns
        assert 'margin_pct' in result.columns
        
        # Product 1: margin = 29.99 - 15.00 = 14.99
        assert abs(result.iloc[0]['margin'] - 14.99) < 0.01
        
    def test_transform_categorizes_price_tiers(self, sample_products):
        """Test price tier categorization."""
        result = ProductsTransformer.transform(sample_products)
        
        assert 'price_tier' in result.columns
        
        # 29.99 -> Economy (25-50)
        assert result.iloc[0]['price_tier'] == 'Economy'
        # 149.99 -> Premium (100-500)
        assert result.iloc[1]['price_tier'] == 'Premium'
        # 599.99 -> Luxury (500+)
        assert result.iloc[2]['price_tier'] == 'Luxury'


class TestDataIntegrity:
    """Test data integrity across transformations."""
    
    def test_no_data_loss_in_pipeline(self):
        """Ensure transformations don't lose data unexpectedly."""
        df = pd.DataFrame({
            'id': range(100),
            'value': np.random.rand(100)
        })
        
        result = clean_column_names(df)
        result = add_surrogate_key(result)
        
        assert len(result) == 100
        
    def test_transformation_is_idempotent(self):
        """Ensure running transformation twice gives same result."""
        df = pd.DataFrame({
            'order_id': [1, 2],
            'customer_id': [100, 101],
            'product_id': [10, 11],
            'quantity': [1, 2],
            'unit_price': [25.0, 50.0],
            'order_date': ['2024-01-01', '2024-01-02']
        })
        
        result1 = OrdersTransformer.transform(df.copy())
        result2 = OrdersTransformer.transform(df.copy())
        
        pd.testing.assert_frame_equal(result1, result2)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
