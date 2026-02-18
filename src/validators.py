"""
Data Quality Validators
=======================
Implement data quality checks including completeness, uniqueness,
validity, consistency, and timeliness checks.
"""

import pandas as pd
import numpy as np
import logging
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum

from .config import config

logger = logging.getLogger(__name__)


class QualityDimension(Enum):
    """Six dimensions of data quality."""
    COMPLETENESS = "completeness"      # No missing values
    UNIQUENESS = "uniqueness"          # No duplicates
    VALIDITY = "validity"              # Values conform to rules
    CONSISTENCY = "consistency"        # Values are consistent across dataset
    TIMELINESS = "timeliness"          # Data is current
    ACCURACY = "accuracy"              # Data is correct


@dataclass
class ValidationResult:
    """Result of a single validation check."""
    check_name: str
    dimension: QualityDimension
    passed: bool
    message: str
    details: Dict[str, Any] = field(default_factory=dict)
    severity: str = "ERROR"  # ERROR, WARNING, INFO


@dataclass
class ValidationReport:
    """Complete validation report for a dataset."""
    dataset_name: str
    timestamp: datetime
    results: List[ValidationResult] = field(default_factory=list)
    row_count: int = 0
    column_count: int = 0
    
    @property
    def passed(self) -> bool:
        """Check if all ERROR-level validations passed."""
        return all(r.passed for r in self.results if r.severity == "ERROR")
    
    @property
    def error_count(self) -> int:
        return sum(1 for r in self.results if not r.passed and r.severity == "ERROR")
    
    @property
    def warning_count(self) -> int:
        return sum(1 for r in self.results if not r.passed and r.severity == "WARNING")
    
    def to_dict(self) -> Dict:
        return {
            'dataset_name': self.dataset_name,
            'timestamp': self.timestamp.isoformat(),
            'passed': self.passed,
            'row_count': self.row_count,
            'column_count': self.column_count,
            'error_count': self.error_count,
            'warning_count': self.warning_count,
            'checks': [
                {
                    'name': r.check_name,
                    'dimension': r.dimension.value,
                    'passed': r.passed,
                    'message': r.message,
                    'severity': r.severity
                }
                for r in self.results
            ]
        }


class DataValidator:
    """
    Validates data quality across multiple dimensions.
    """
    
    def __init__(self, dataset_name: str):
        self.dataset_name = dataset_name
        self.checks: List[callable] = []
        
    def add_check(self, check_func: callable):
        """Add a validation check."""
        self.checks.append(check_func)
        return self
        
    def validate(self, df: pd.DataFrame) -> ValidationReport:
        """Run all validation checks and return report."""
        report = ValidationReport(
            dataset_name=self.dataset_name,
            timestamp=datetime.now(),
            row_count=len(df),
            column_count=len(df.columns)
        )
        
        for check in self.checks:
            try:
                result = check(df)
                report.results.append(result)
                status = "✓" if result.passed else "✗"
                logger.info(f"{status} {result.check_name}: {result.message}")
            except Exception as e:
                logger.error(f"Validation check failed: {e}")
                report.results.append(ValidationResult(
                    check_name=check.__name__,
                    dimension=QualityDimension.VALIDITY,
                    passed=False,
                    message=f"Check failed with error: {e}",
                    severity="ERROR"
                ))
                
        return report


# ============================================
# Completeness Checks
# ============================================

def check_no_nulls(column: str, max_null_pct: float = 0.0):
    """Check that a column has no (or limited) null values."""
    def _check(df: pd.DataFrame) -> ValidationResult:
        null_count = df[column].isnull().sum()
        null_pct = (null_count / len(df)) * 100 if len(df) > 0 else 0
        passed = null_pct <= max_null_pct
        
        return ValidationResult(
            check_name=f"null_check_{column}",
            dimension=QualityDimension.COMPLETENESS,
            passed=passed,
            message=f"Column '{column}' has {null_pct:.2f}% null values (threshold: {max_null_pct}%)",
            details={'null_count': null_count, 'null_percentage': null_pct}
        )
    return _check


def check_required_columns(required: List[str]):
    """Check that all required columns are present."""
    def _check(df: pd.DataFrame) -> ValidationResult:
        missing = [col for col in required if col not in df.columns]
        passed = len(missing) == 0
        
        return ValidationResult(
            check_name="required_columns",
            dimension=QualityDimension.COMPLETENESS,
            passed=passed,
            message=f"Missing columns: {missing}" if missing else "All required columns present",
            details={'missing_columns': missing}
        )
    return _check


# ============================================
# Uniqueness Checks
# ============================================

def check_unique(columns: List[str], max_duplicate_pct: float = 0.0):
    """Check for duplicate values in specified columns."""
    def _check(df: pd.DataFrame) -> ValidationResult:
        duplicate_count = df.duplicated(subset=columns, keep=False).sum()
        duplicate_pct = (duplicate_count / len(df)) * 100 if len(df) > 0 else 0
        passed = duplicate_pct <= max_duplicate_pct
        
        return ValidationResult(
            check_name=f"unique_check_{'_'.join(columns)}",
            dimension=QualityDimension.UNIQUENESS,
            passed=passed,
            message=f"Columns {columns} have {duplicate_pct:.2f}% duplicates (threshold: {max_duplicate_pct}%)",
            details={'duplicate_count': duplicate_count, 'duplicate_percentage': duplicate_pct}
        )
    return _check


# ============================================
# Validity Checks
# ============================================

def check_values_in_set(column: str, valid_values: set):
    """Check that all values in a column are in the valid set."""
    def _check(df: pd.DataFrame) -> ValidationResult:
        invalid = df[~df[column].isin(valid_values)][column].unique()
        passed = len(invalid) == 0
        
        return ValidationResult(
            check_name=f"valid_values_{column}",
            dimension=QualityDimension.VALIDITY,
            passed=passed,
            message=f"Invalid values in '{column}': {list(invalid)[:5]}" if not passed else f"All values in '{column}' are valid",
            details={'invalid_values': list(invalid)}
        )
    return _check


def check_range(column: str, min_val: Optional[float] = None, max_val: Optional[float] = None):
    """Check that numeric values are within a valid range."""
    def _check(df: pd.DataFrame) -> ValidationResult:
        violations = 0
        if min_val is not None:
            violations += (df[column] < min_val).sum()
        if max_val is not None:
            violations += (df[column] > max_val).sum()
            
        passed = violations == 0
        
        return ValidationResult(
            check_name=f"range_check_{column}",
            dimension=QualityDimension.VALIDITY,
            passed=passed,
            message=f"Column '{column}' has {violations} values outside range [{min_val}, {max_val}]",
            details={'violation_count': violations, 'min': min_val, 'max': max_val}
        )
    return _check


def check_regex(column: str, pattern: str, description: str = "pattern"):
    """Check that string values match a regex pattern."""
    import re
    
    def _check(df: pd.DataFrame) -> ValidationResult:
        regex = re.compile(pattern)
        non_matching = df[~df[column].astype(str).str.match(pattern, na=False)]
        violations = len(non_matching)
        passed = violations == 0
        
        return ValidationResult(
            check_name=f"regex_check_{column}",
            dimension=QualityDimension.VALIDITY,
            passed=passed,
            message=f"Column '{column}' has {violations} values not matching {description}",
            details={'violation_count': violations}
        )
    return _check


# ============================================
# Consistency Checks
# ============================================

def check_referential_integrity(column: str, reference_df: pd.DataFrame, reference_column: str):
    """Check that all values in column exist in reference table."""
    def _check(df: pd.DataFrame) -> ValidationResult:
        valid_refs = set(reference_df[reference_column].unique())
        invalid = df[~df[column].isin(valid_refs)][column].unique()
        passed = len(invalid) == 0
        
        return ValidationResult(
            check_name=f"referential_integrity_{column}",
            dimension=QualityDimension.CONSISTENCY,
            passed=passed,
            message=f"Found {len(invalid)} orphan values in '{column}'",
            details={'orphan_values': list(invalid)[:10]}
        )
    return _check


def check_cross_field(rule_func: callable, rule_name: str):
    """Check a custom cross-field business rule."""
    def _check(df: pd.DataFrame) -> ValidationResult:
        violations = df[~df.apply(rule_func, axis=1)]
        passed = len(violations) == 0
        
        return ValidationResult(
            check_name=f"cross_field_{rule_name}",
            dimension=QualityDimension.CONSISTENCY,
            passed=passed,
            message=f"Rule '{rule_name}' violated by {len(violations)} rows",
            details={'violation_count': len(violations)}
        )
    return _check


# ============================================
# Timeliness Checks
# ============================================

def check_date_recency(column: str, max_age_days: int):
    """Check that dates are within a certain age."""
    def _check(df: pd.DataFrame) -> ValidationResult:
        cutoff = datetime.now() - pd.Timedelta(days=max_age_days)
        old_records = (pd.to_datetime(df[column]) < cutoff).sum()
        passed = old_records == 0
        
        return ValidationResult(
            check_name=f"recency_check_{column}",
            dimension=QualityDimension.TIMELINESS,
            passed=passed,
            message=f"Column '{column}' has {old_records} records older than {max_age_days} days",
            details={'old_record_count': old_records},
            severity="WARNING"
        )
    return _check


# ============================================
# Pre-configured Validators
# ============================================

def create_orders_validator() -> DataValidator:
    """Create validator for orders data."""
    validator = DataValidator("orders")
    validator.add_check(check_required_columns(['order_id', 'customer_id', 'product_id', 'quantity', 'unit_price']))
    validator.add_check(check_unique(['order_id'], max_duplicate_pct=2.0))  # Allow up to 2% dupes (will be deduped in transform)
    validator.add_check(check_no_nulls('order_id'))
    validator.add_check(check_no_nulls('customer_id'))
    validator.add_check(check_range('quantity', min_val=1, max_val=10000))
    validator.add_check(check_range('unit_price', min_val=0.01))
    return validator


def create_customers_validator() -> DataValidator:
    """Create validator for customers data."""
    validator = DataValidator("customers")
    validator.add_check(check_required_columns(['customer_id', 'name', 'email']))
    validator.add_check(check_unique(['customer_id']))
    validator.add_check(check_unique(['email'], max_duplicate_pct=5.0))  # Allow some email dupes (family accounts)
    validator.add_check(check_no_nulls('customer_id'))
    validator.add_check(check_no_nulls('email', max_null_pct=5.0))  # Allow some missing emails
    return validator


def create_products_validator() -> DataValidator:
    """Create validator for products data."""
    validator = DataValidator("products")
    validator.add_check(check_required_columns(['product_id', 'name', 'price', 'category']))
    validator.add_check(check_unique(['product_id']))
    validator.add_check(check_no_nulls('product_id'))
    validator.add_check(check_range('price', min_val=0.01))
    return validator
