"""
Pipeline Metrics Visualization
==============================
Generate visualizations of pipeline execution metrics.
"""

import json
import sqlite3
from pathlib import Path
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import numpy as np
from datetime import datetime


def load_pipeline_summary():
    """Load the pipeline summary from JSON."""
    summary_path = Path("results/pipeline_summary.json")
    if summary_path.exists():
        with open(summary_path) as f:
            return json.load(f)
    return None


def query_warehouse_stats():
    """Get statistics from the data warehouse."""
    db_path = Path("database/warehouse.db")
    if not db_path.exists():
        return None
    
    conn = sqlite3.connect(db_path)
    stats = {}
    
    # Table row counts
    tables = ['dim_customer', 'dim_product', 'dim_date', 'dim_inventory', 
              'fact_orders', 'fact_daily_sales']
    for table in tables:
        try:
            cursor = conn.execute(f"SELECT COUNT(*) FROM {table}")
            stats[table] = cursor.fetchone()[0]
        except:
            stats[table] = 0
    
    # Revenue by category
    try:
        cursor = conn.execute("""
            SELECT dp.category, SUM(fo.final_amount) as revenue
            FROM fact_orders fo
            JOIN dim_product dp ON fo.product_sk = dp.product_sk
            GROUP BY dp.category
            ORDER BY revenue DESC
        """)
        stats['revenue_by_category'] = cursor.fetchall()
    except:
        stats['revenue_by_category'] = []
    
    # Orders by month
    try:
        cursor = conn.execute("""
            SELECT dd.month, dd.year, COUNT(*) as orders, SUM(fo.final_amount) as revenue
            FROM fact_orders fo
            JOIN dim_date dd ON fo.date_key = dd.date_key
            GROUP BY dd.year, dd.month
            ORDER BY dd.year, dd.month
        """)
        stats['orders_by_month'] = cursor.fetchall()
    except:
        stats['orders_by_month'] = []
    
    conn.close()
    return stats


def create_visualization():
    """Create pipeline metrics visualization."""
    summary = load_pipeline_summary()
    db_stats = query_warehouse_stats()
    
    if not summary or not db_stats:
        print("No data to visualize")
        return
    
    # Create figure with subplots
    fig = plt.figure(figsize=(16, 12))
    fig.suptitle('ETL Pipeline Metrics Dashboard', fontsize=16, fontweight='bold')
    
    # 1. Pipeline Task Timeline
    ax1 = fig.add_subplot(2, 3, 1)
    tasks = summary.get('task_details', [])
    task_names = [t['name'] for t in tasks]
    durations = [t['duration_seconds'] for t in tasks]
    statuses = [t['status'] for t in tasks]
    colors = ['#2ecc71' if s == 'success' else '#e74c3c' for s in statuses]
    
    y_pos = np.arange(len(task_names))
    bars = ax1.barh(y_pos, durations, color=colors)
    ax1.set_yticks(y_pos)
    ax1.set_yticklabels(task_names)
    ax1.set_xlabel('Duration (seconds)')
    ax1.set_title('Task Execution Time')
    ax1.invert_yaxis()
    
    # Add value labels
    for i, (bar, dur) in enumerate(zip(bars, durations)):
        ax1.text(bar.get_width() + 0.001, bar.get_y() + bar.get_height()/2, 
                f'{dur:.3f}s', va='center', fontsize=8)
    
    # 2. Rows Processed per Task
    ax2 = fig.add_subplot(2, 3, 2)
    rows = [t['rows_processed'] for t in tasks]
    colors2 = plt.cm.Blues(np.linspace(0.4, 0.9, len(tasks)))
    bars2 = ax2.barh(y_pos, rows, color=colors2)
    ax2.set_yticks(y_pos)
    ax2.set_yticklabels(task_names)
    ax2.set_xlabel('Rows Processed')
    ax2.set_title('Data Volume per Task')
    ax2.invert_yaxis()
    
    for bar, r in zip(bars2, rows):
        if r > 0:
            ax2.text(bar.get_width() + 50, bar.get_y() + bar.get_height()/2, 
                    f'{r:,}', va='center', fontsize=8)
    
    # 3. Data Warehouse Table Sizes
    ax3 = fig.add_subplot(2, 3, 3)
    tables = list(db_stats.keys())[:6]  # First 6 are table counts
    sizes = [db_stats[t] for t in tables]
    colors3 = ['#3498db' if 'dim' in t else '#e74c3c' for t in tables]
    
    bars3 = ax3.bar(range(len(tables)), sizes, color=colors3)
    ax3.set_xticks(range(len(tables)))
    ax3.set_xticklabels([t.replace('_', '\n') for t in tables], fontsize=8)
    ax3.set_ylabel('Row Count')
    ax3.set_title('Warehouse Table Sizes')
    
    # Legend for dimension vs fact
    dim_patch = mpatches.Patch(color='#3498db', label='Dimension')
    fact_patch = mpatches.Patch(color='#e74c3c', label='Fact')
    ax3.legend(handles=[dim_patch, fact_patch], loc='upper right', fontsize=8)
    
    # 4. Revenue by Category (Pie)
    ax4 = fig.add_subplot(2, 3, 4)
    if db_stats.get('revenue_by_category'):
        categories = [r[0] for r in db_stats['revenue_by_category']]
        revenues = [r[1] for r in db_stats['revenue_by_category']]
        colors4 = plt.cm.Set3(np.linspace(0, 1, len(categories)))
        
        wedges, texts, autotexts = ax4.pie(revenues, labels=categories, autopct='%1.1f%%',
                                           colors=colors4, startangle=90)
        ax4.set_title('Revenue by Product Category')
        plt.setp(autotexts, size=8)
        plt.setp(texts, size=8)
    
    # 5. Orders Trend
    ax5 = fig.add_subplot(2, 3, 5)
    if db_stats.get('orders_by_month'):
        months = [f"{r[1]}-{r[0]:02d}" for r in db_stats['orders_by_month']]
        order_counts = [r[2] for r in db_stats['orders_by_month']]
        
        ax5.plot(range(len(months)), order_counts, marker='o', linewidth=2, color='#3498db')
        ax5.fill_between(range(len(months)), order_counts, alpha=0.3, color='#3498db')
        
        # Show only every nth label to avoid crowding
        step = max(1, len(months) // 6)
        ax5.set_xticks(range(0, len(months), step))
        ax5.set_xticklabels([months[i] for i in range(0, len(months), step)], rotation=45)
        ax5.set_xlabel('Month')
        ax5.set_ylabel('Order Count')
        ax5.set_title('Monthly Order Trend')
    
    # 6. Summary Stats Box
    ax6 = fig.add_subplot(2, 3, 6)
    ax6.axis('off')
    
    summary_text = f"""
    Pipeline Execution Summary
    ══════════════════════════
    
    Status: {summary.get('status', 'N/A')}
    Duration: {summary.get('duration_seconds', 0):.2f} seconds
    
    Tasks Completed: {summary.get('tasks_succeeded', 0)}/{summary.get('tasks_total', 0)}
    Total Rows Processed: {summary.get('total_rows_processed', 0):,}
    
    Warehouse Stats:
    • Customers: {db_stats.get('dim_customer', 0):,}
    • Products: {db_stats.get('dim_product', 0):,}
    • Orders: {db_stats.get('fact_orders', 0):,}
    • Daily Aggregates: {db_stats.get('fact_daily_sales', 0):,}
    
    Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
    """
    
    ax6.text(0.1, 0.9, summary_text, transform=ax6.transAxes, fontsize=10,
             verticalalignment='top', fontfamily='monospace',
             bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.5))
    
    plt.tight_layout()
    
    # Save
    output_path = Path("results/pipeline_metrics.png")
    output_path.parent.mkdir(exist_ok=True)
    plt.savefig(output_path, dpi=150, bbox_inches='tight')
    print(f"✓ Visualization saved to {output_path}")
    
    plt.close()


if __name__ == "__main__":
    create_visualization()
