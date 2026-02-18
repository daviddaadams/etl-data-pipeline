"""
Data Extractors
===============
Extract data from various sources (CSV files simulating different systems).
Implements connector pattern for extensibility.
"""

import pandas as pd
import logging
from pathlib import Path
from typing import Dict, Optional, Protocol
from abc import ABC, abstractmethod
from datetime import datetime

from .config import config

logger = logging.getLogger(__name__)


class DataExtractor(ABC):
    """Abstract base class for data extractors."""
    
    @abstractmethod
    def extract(self) -> pd.DataFrame:
        """Extract data and return as DataFrame."""
        pass
    
    @abstractmethod
    def validate_source(self) -> bool:
        """Validate that the data source exists and is accessible."""
        pass


class CSVExtractor(DataExtractor):
    """Extract data from CSV files."""
    
    def __init__(self, file_path: Path, encoding: str = "utf-8"):
        self.file_path = file_path
        self.encoding = encoding
        self.extraction_timestamp = None
        
    def validate_source(self) -> bool:
        """Check if CSV file exists and is readable."""
        if not self.file_path.exists():
            logger.error(f"Source file not found: {self.file_path}")
            return False
        if self.file_path.stat().st_size == 0:
            logger.error(f"Source file is empty: {self.file_path}")
            return False
        return True
    
    def extract(self) -> pd.DataFrame:
        """
        Extract data from CSV file.
        
        Returns:
            pd.DataFrame: Extracted data with metadata columns added.
        """
        if not self.validate_source():
            raise FileNotFoundError(f"Cannot extract from {self.file_path}")
        
        logger.info(f"Extracting data from {self.file_path}")
        self.extraction_timestamp = datetime.now()
        
        df = pd.read_csv(self.file_path, encoding=self.encoding)
        
        # Add extraction metadata
        df['_extracted_at'] = self.extraction_timestamp
        df['_source_file'] = str(self.file_path.name)
        
        logger.info(f"Extracted {len(df)} rows from {self.file_path.name}")
        return df


class MultiSourceExtractor:
    """
    Orchestrates extraction from multiple data sources.
    Implements the Extract phase of ETL.
    """
    
    def __init__(self):
        self.extractors: Dict[str, DataExtractor] = {}
        self.extracted_data: Dict[str, pd.DataFrame] = {}
        self.metrics = {
            'sources_processed': 0,
            'total_rows_extracted': 0,
            'extraction_errors': 0,
            'start_time': None,
            'end_time': None
        }
        
    def register_source(self, name: str, extractor: DataExtractor):
        """Register a data source with its extractor."""
        self.extractors[name] = extractor
        logger.debug(f"Registered extractor for source: {name}")
        
    def extract_all(self) -> Dict[str, pd.DataFrame]:
        """
        Extract data from all registered sources.
        
        Returns:
            Dict[str, pd.DataFrame]: Dictionary mapping source names to DataFrames.
        """
        self.metrics['start_time'] = datetime.now()
        self.extracted_data = {}
        
        for name, extractor in self.extractors.items():
            try:
                logger.info(f"Processing source: {name}")
                df = extractor.extract()
                self.extracted_data[name] = df
                self.metrics['sources_processed'] += 1
                self.metrics['total_rows_extracted'] += len(df)
            except Exception as e:
                logger.error(f"Failed to extract from {name}: {e}")
                self.metrics['extraction_errors'] += 1
                
        self.metrics['end_time'] = datetime.now()
        return self.extracted_data
    
    def get_metrics(self) -> Dict:
        """Return extraction metrics."""
        duration = None
        if self.metrics['start_time'] and self.metrics['end_time']:
            duration = (self.metrics['end_time'] - self.metrics['start_time']).total_seconds()
        return {**self.metrics, 'duration_seconds': duration}


def create_extractors() -> MultiSourceExtractor:
    """
    Factory function to create and configure extractors for all data sources.
    
    Returns:
        MultiSourceExtractor: Configured extractor with all sources registered.
    """
    multi_extractor = MultiSourceExtractor()
    
    for source_name, filename in config.data_sources.sources.items():
        file_path = config.data_sources.raw_data_path / filename
        extractor = CSVExtractor(file_path)
        multi_extractor.register_source(source_name, extractor)
        
    return multi_extractor
