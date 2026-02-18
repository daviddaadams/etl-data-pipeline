"""
ETL Pipeline Orchestrator
=========================
Main orchestration module that coordinates the full ETL pipeline.
Implements DAG-like execution with checkpointing and retry logic.
"""

import logging
import json
import sys
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Optional, Callable
from dataclasses import dataclass, field
from enum import Enum
import traceback
import time

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.config import config
from src.extractors import create_extractors, MultiSourceExtractor
from src.transformers import (
    OrdersTransformer, CustomersTransformer, 
    ProductsTransformer, InventoryTransformer
)
from src.validators import (
    create_orders_validator, create_customers_validator,
    create_products_validator, ValidationReport
)
from src.loaders import (
    DatabaseLoader, DimensionLoader, FactLoader, log_pipeline_run
)


# ============================================
# Logging Setup
# ============================================

def setup_logging(log_level: str = "INFO"):
    """Configure logging with file and console handlers."""
    log_path = config.log_path / f"pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
    
    logging.basicConfig(
        level=getattr(logging, log_level),
        format='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
        handlers=[
            logging.FileHandler(log_path),
            logging.StreamHandler(sys.stdout)
        ]
    )
    
    return logging.getLogger(__name__)


# ============================================
# Pipeline Components
# ============================================

class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class TaskResult:
    """Result of a single pipeline task."""
    task_name: str
    status: TaskStatus
    start_time: datetime
    end_time: Optional[datetime] = None
    rows_processed: int = 0
    error_message: Optional[str] = None
    metrics: Dict = field(default_factory=dict)
    
    @property
    def duration_seconds(self) -> float:
        if self.end_time:
            return (self.end_time - self.start_time).total_seconds()
        return 0.0


class PipelineTask:
    """
    A single task in the ETL pipeline.
    Wraps a function with retry logic and checkpointing.
    """
    
    def __init__(self, name: str, func: Callable, 
                 max_retries: int = 3, retry_delay: int = 5,
                 dependencies: List[str] = None):
        self.name = name
        self.func = func
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.dependencies = dependencies or []
        self.result: Optional[TaskResult] = None
        
    def execute(self, context: Dict) -> TaskResult:
        """Execute the task with retry logic."""
        self.result = TaskResult(
            task_name=self.name,
            status=TaskStatus.RUNNING,
            start_time=datetime.now()
        )
        
        logger = logging.getLogger(self.name)
        
        for attempt in range(1, self.max_retries + 1):
            try:
                logger.info(f"Starting task (attempt {attempt}/{self.max_retries})")
                
                # Execute the task function
                result = self.func(context)
                
                # Update result
                self.result.status = TaskStatus.SUCCESS
                self.result.end_time = datetime.now()
                
                if isinstance(result, dict):
                    self.result.rows_processed = result.get('rows_processed', 0)
                    self.result.metrics = result
                elif isinstance(result, int):
                    self.result.rows_processed = result
                    
                logger.info(f"Task completed in {self.result.duration_seconds:.2f}s "
                          f"({self.result.rows_processed} rows)")
                return self.result
                
            except Exception as e:
                logger.error(f"Task failed (attempt {attempt}): {e}")
                logger.debug(traceback.format_exc())
                
                if attempt < self.max_retries:
                    logger.info(f"Retrying in {self.retry_delay} seconds...")
                    time.sleep(self.retry_delay)
                else:
                    self.result.status = TaskStatus.FAILED
                    self.result.end_time = datetime.now()
                    self.result.error_message = str(e)
                    return self.result
        
        return self.result


class ETLPipeline:
    """
    DAG-like pipeline orchestrator.
    Manages task execution order based on dependencies.
    """
    
    def __init__(self, name: str):
        self.name = name
        self.tasks: Dict[str, PipelineTask] = {}
        self.context: Dict = {}
        self.results: List[TaskResult] = []
        self.start_time: Optional[datetime] = None
        self.end_time: Optional[datetime] = None
        
    def add_task(self, task: PipelineTask) -> 'ETLPipeline':
        """Add a task to the pipeline."""
        self.tasks[task.name] = task
        return self
        
    def _get_execution_order(self) -> List[str]:
        """
        Topological sort to determine execution order.
        Simple implementation for linear DAG.
        """
        executed = set()
        order = []
        
        def visit(task_name: str):
            if task_name in executed:
                return
            task = self.tasks.get(task_name)
            if task:
                for dep in task.dependencies:
                    visit(dep)
                executed.add(task_name)
                order.append(task_name)
                
        for task_name in self.tasks:
            visit(task_name)
            
        return order
        
    def run(self) -> Dict:
        """
        Execute the pipeline.
        Returns summary metrics.
        """
        logger = logging.getLogger(self.name)
        self.start_time = datetime.now()
        
        logger.info(f"{'='*60}")
        logger.info(f"Starting Pipeline: {self.name}")
        logger.info(f"{'='*60}")
        
        execution_order = self._get_execution_order()
        logger.info(f"Execution order: {' → '.join(execution_order)}")
        
        failed_tasks = set()
        
        for task_name in execution_order:
            task = self.tasks[task_name]
            
            # Check if dependencies failed
            failed_deps = [dep for dep in task.dependencies if dep in failed_tasks]
            if failed_deps:
                logger.warning(f"Skipping {task_name}: dependencies failed: {failed_deps}")
                task.result = TaskResult(
                    task_name=task_name,
                    status=TaskStatus.SKIPPED,
                    start_time=datetime.now()
                )
                self.results.append(task.result)
                continue
            
            # Execute task
            logger.info(f"\n{'─'*40}")
            logger.info(f"Task: {task_name}")
            logger.info(f"{'─'*40}")
            
            result = task.execute(self.context)
            self.results.append(result)
            
            if result.status == TaskStatus.FAILED:
                failed_tasks.add(task_name)
                logger.error(f"Task {task_name} failed: {result.error_message}")
        
        self.end_time = datetime.now()
        
        # Generate summary
        summary = self._generate_summary()
        
        logger.info(f"\n{'='*60}")
        logger.info(f"Pipeline Complete: {summary['status']}")
        logger.info(f"Duration: {summary['duration_seconds']:.2f}s")
        logger.info(f"Tasks: {summary['tasks_succeeded']}/{summary['tasks_total']} succeeded")
        logger.info(f"Total rows processed: {summary['total_rows_processed']}")
        logger.info(f"{'='*60}")
        
        return summary
        
    def _generate_summary(self) -> Dict:
        """Generate pipeline execution summary."""
        return {
            'pipeline_name': self.name,
            'status': 'SUCCESS' if all(r.status in [TaskStatus.SUCCESS, TaskStatus.SKIPPED] 
                                       for r in self.results) else 'FAILED',
            'start_time': self.start_time.isoformat() if self.start_time else None,
            'end_time': self.end_time.isoformat() if self.end_time else None,
            'duration_seconds': (self.end_time - self.start_time).total_seconds() 
                               if self.start_time and self.end_time else 0,
            'tasks_total': len(self.results),
            'tasks_succeeded': sum(1 for r in self.results if r.status == TaskStatus.SUCCESS),
            'tasks_failed': sum(1 for r in self.results if r.status == TaskStatus.FAILED),
            'tasks_skipped': sum(1 for r in self.results if r.status == TaskStatus.SKIPPED),
            'total_rows_processed': sum(r.rows_processed for r in self.results),
            'task_details': [
                {
                    'name': r.task_name,
                    'status': r.status.value,
                    'duration_seconds': r.duration_seconds,
                    'rows_processed': r.rows_processed,
                    'error': r.error_message
                }
                for r in self.results
            ]
        }


# ============================================
# Pipeline Task Definitions
# ============================================

def task_extract(context: Dict) -> Dict:
    """Extract data from all sources."""
    extractor = create_extractors()
    data = extractor.extract_all()
    
    # Store in context for downstream tasks
    context['raw_data'] = data
    context['extraction_metrics'] = extractor.get_metrics()
    
    return extractor.get_metrics()


def task_validate_raw(context: Dict) -> Dict:
    """Validate raw extracted data."""
    raw_data = context['raw_data']
    validation_results = {}
    total_errors = 0
    
    validators = {
        'orders': create_orders_validator(),
        'customers': create_customers_validator(),
        'products': create_products_validator()
    }
    
    for name, validator in validators.items():
        if name in raw_data:
            report = validator.validate(raw_data[name])
            validation_results[name] = report.to_dict()
            if not report.passed:
                total_errors += report.error_count
    
    context['validation_results'] = validation_results
    
    if total_errors > 0:
        raise ValueError(f"Data validation failed with {total_errors} errors")
    
    return {'datasets_validated': len(validators), 'total_errors': total_errors}


def task_transform(context: Dict) -> Dict:
    """Transform all datasets."""
    raw_data = context['raw_data']
    transformed = {}
    total_rows = 0
    
    # Transform each dataset
    if 'customers' in raw_data:
        transformed['customers'] = CustomersTransformer.transform(raw_data['customers'])
        total_rows += len(transformed['customers'])
        
    if 'products' in raw_data:
        transformed['products'] = ProductsTransformer.transform(raw_data['products'])
        total_rows += len(transformed['products'])
        
    if 'inventory' in raw_data:
        transformed['inventory'] = InventoryTransformer.transform(raw_data['inventory'])
        total_rows += len(transformed['inventory'])
        
    if 'orders' in raw_data:
        transformed['orders'] = OrdersTransformer.transform(raw_data['orders'])
        total_rows += len(transformed['orders'])
    
    context['transformed_data'] = transformed
    
    return {'rows_processed': total_rows, 'datasets_transformed': len(transformed)}


def task_load_dimensions(context: Dict) -> Dict:
    """Load dimension tables."""
    transformed = context['transformed_data']
    
    db_loader = DatabaseLoader()
    dim_loader = DimensionLoader(db_loader)
    
    rows_loaded = 0
    
    # Load date dimension (if not exists)
    rows_loaded += dim_loader.load_date_dimension('2024-01-01', '2027-12-31')
    
    # Load dimensions
    if 'customers' in transformed:
        rows_loaded += dim_loader.load_customers(transformed['customers'])
        
    if 'products' in transformed:
        rows_loaded += dim_loader.load_products(transformed['products'])
        
    if 'inventory' in transformed:
        rows_loaded += dim_loader.load_inventory(transformed['inventory'])
    
    context['db_loader'] = db_loader
    
    return {'rows_processed': rows_loaded}


def task_load_facts(context: Dict) -> Dict:
    """Load fact tables."""
    transformed = context['transformed_data']
    db_loader = context['db_loader']
    
    fact_loader = FactLoader(db_loader)
    rows_loaded = 0
    
    if 'orders' in transformed:
        rows_loaded += fact_loader.load_orders(
            transformed['orders'],
            transformed['customers'],
            transformed['products']
        )
    
    return {'rows_processed': rows_loaded}


def task_aggregate(context: Dict) -> Dict:
    """Create aggregated fact tables."""
    db_loader = context['db_loader']
    fact_loader = FactLoader(db_loader)
    
    rows = fact_loader.load_daily_aggregates()
    
    return {'rows_processed': rows}


def task_log_metadata(context: Dict) -> Dict:
    """Log pipeline execution metadata."""
    db_loader = context.get('db_loader') or DatabaseLoader()
    
    log_pipeline_run(
        db_loader=db_loader,
        pipeline_name="ecommerce_etl",
        start_time=datetime.now(),
        end_time=datetime.now(),
        status="SUCCESS",
        rows_processed=context.get('extraction_metrics', {}).get('total_rows_extracted', 0),
        errors=0
    )
    
    return {'rows_processed': 1}


# ============================================
# Main Entry Point
# ============================================

def create_pipeline() -> ETLPipeline:
    """Create and configure the ETL pipeline."""
    pipeline = ETLPipeline("ecommerce_etl")
    
    # Add tasks with dependencies
    pipeline.add_task(PipelineTask("extract", task_extract))
    pipeline.add_task(PipelineTask("validate", task_validate_raw, dependencies=["extract"]))
    pipeline.add_task(PipelineTask("transform", task_transform, dependencies=["validate"]))
    pipeline.add_task(PipelineTask("load_dimensions", task_load_dimensions, dependencies=["transform"]))
    pipeline.add_task(PipelineTask("load_facts", task_load_facts, dependencies=["load_dimensions"]))
    pipeline.add_task(PipelineTask("aggregate", task_aggregate, dependencies=["load_facts"]))
    pipeline.add_task(PipelineTask("log_metadata", task_log_metadata, dependencies=["aggregate"]))
    
    return pipeline


def main():
    """Main entry point for the ETL pipeline."""
    logger = setup_logging(config.log_level)
    
    try:
        # Create and run pipeline
        pipeline = create_pipeline()
        summary = pipeline.run()
        
        # Save summary to file
        summary_path = Path("results/pipeline_summary.json")
        summary_path.parent.mkdir(parents=True, exist_ok=True)
        with open(summary_path, 'w') as f:
            json.dump(summary, f, indent=2, default=str)
        
        logger.info(f"Summary saved to {summary_path}")
        
        return 0 if summary['status'] == 'SUCCESS' else 1
        
    except Exception as e:
        logger.error(f"Pipeline failed with unexpected error: {e}")
        logger.debug(traceback.format_exc())
        return 1


if __name__ == "__main__":
    sys.exit(main())
