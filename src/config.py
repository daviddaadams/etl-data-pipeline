"""
Configuration Management for ETL Pipeline
==========================================
Centralized configuration using dataclasses for type safety and validation.
"""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional
import os


@dataclass
class DatabaseConfig:
    """Database connection configuration."""
    db_path: Path = Path("database/warehouse.db")
    schema_name: str = "analytics"
    

@dataclass
class DataSourceConfig:
    """Configuration for data source files."""
    raw_data_path: Path = Path("data/raw")
    processed_data_path: Path = Path("data/processed")
    sources: Dict[str, str] = field(default_factory=lambda: {
        "orders": "orders.csv",
        "customers": "customers.csv", 
        "products": "products.csv",
        "inventory": "inventory.csv"
    })


@dataclass
class DataQualityConfig:
    """Data quality thresholds and rules."""
    max_null_percentage: float = 5.0
    max_duplicate_percentage: float = 1.0
    min_rows_expected: int = 100
    date_range_days: int = 365
    

@dataclass  
class PipelineConfig:
    """Main pipeline configuration."""
    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    data_sources: DataSourceConfig = field(default_factory=DataSourceConfig)
    quality: DataQualityConfig = field(default_factory=DataQualityConfig)
    
    # Logging
    log_path: Path = Path("logs")
    log_level: str = "INFO"
    
    # Pipeline behavior
    batch_size: int = 1000
    max_retries: int = 3
    retry_delay_seconds: int = 5
    checkpoint_enabled: bool = True
    checkpoint_path: Path = Path("data/processed/.checkpoints")
    
    def __post_init__(self):
        """Ensure all directories exist."""
        for path in [
            self.log_path,
            self.data_sources.raw_data_path,
            self.data_sources.processed_data_path,
            self.database.db_path.parent,
            self.checkpoint_path
        ]:
            path.mkdir(parents=True, exist_ok=True)


# Global configuration instance
config = PipelineConfig()
