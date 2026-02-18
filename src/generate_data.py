"""
Sample Data Generator
=====================
Generate realistic e-commerce data for the ETL pipeline.
Creates CSV files for orders, customers, products, and inventory.
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from pathlib import Path
import random
import string

# Set seed for reproducibility
np.random.seed(42)
random.seed(42)


def generate_customers(n: int = 1000) -> pd.DataFrame:
    """Generate customer data with realistic attributes."""
    
    first_names = ['James', 'Mary', 'John', 'Patricia', 'Robert', 'Jennifer', 'Michael', 
                   'Linda', 'William', 'Elizabeth', 'David', 'Barbara', 'Richard', 'Susan',
                   'Joseph', 'Jessica', 'Thomas', 'Sarah', 'Charles', 'Karen', 'Emma', 'Olivia',
                   'Liam', 'Noah', 'Ava', 'Sophia', 'Isabella', 'Mia', 'Lucas', 'Mason']
    
    last_names = ['Smith', 'Johnson', 'Williams', 'Brown', 'Jones', 'Garcia', 'Miller',
                  'Davis', 'Rodriguez', 'Martinez', 'Hernandez', 'Lopez', 'Gonzalez',
                  'Wilson', 'Anderson', 'Thomas', 'Taylor', 'Moore', 'Jackson', 'Martin',
                  'Lee', 'Perez', 'Thompson', 'White', 'Harris', 'Sanchez', 'Clark', 'Ramirez']
    
    cities = [
        ('New York', 'USA'), ('Los Angeles', 'USA'), ('Chicago', 'USA'), ('Houston', 'USA'),
        ('Phoenix', 'USA'), ('London', 'UK'), ('Manchester', 'UK'), ('Birmingham', 'UK'),
        ('Toronto', 'Canada'), ('Vancouver', 'Canada'), ('Sydney', 'Australia'),
        ('Melbourne', 'Australia'), ('Berlin', 'Germany'), ('Munich', 'Germany'),
        ('Paris', 'France'), ('Lyon', 'France'), ('Tokyo', 'Japan'), ('Osaka', 'Japan')
    ]
    
    segments = ['Consumer', 'Corporate', 'Home Office', 'Small Business']
    segment_weights = [0.5, 0.25, 0.15, 0.1]
    
    domains = ['gmail.com', 'yahoo.com', 'hotmail.com', 'outlook.com', 'icloud.com']
    
    customers = []
    for i in range(1, n + 1):
        first = random.choice(first_names)
        last = random.choice(last_names)
        name = f"{first} {last}"
        
        # Create unique email with some variation
        email_prefix = f"{first.lower()}.{last.lower()}{random.randint(1, 999)}"
        email = f"{email_prefix}@{random.choice(domains)}"
        
        city, country = random.choice(cities)
        segment = random.choices(segments, weights=segment_weights)[0]
        
        # Some customers have missing data (realistic)
        if random.random() < 0.02:  # 2% missing emails
            email = None
        
        customers.append({
            'customer_id': i,
            'name': name,
            'email': email,
            'city': city,
            'country': country,
            'segment': segment,
            'registration_date': datetime.now() - timedelta(days=random.randint(30, 1000))
        })
    
    return pd.DataFrame(customers)


def generate_products(n: int = 200) -> pd.DataFrame:
    """Generate product catalog with categories and pricing."""
    
    categories = {
        'Electronics': [
            ('Laptop', 500, 1500), ('Smartphone', 200, 1200), ('Tablet', 150, 800),
            ('Headphones', 20, 300), ('Smart Watch', 100, 500), ('Camera', 200, 1500),
            ('Speaker', 30, 400), ('Monitor', 100, 800), ('Keyboard', 20, 200)
        ],
        'Furniture': [
            ('Desk', 100, 500), ('Chair', 50, 400), ('Bookshelf', 80, 300),
            ('Couch', 300, 2000), ('Table', 100, 800), ('Bed Frame', 200, 1500),
            ('Cabinet', 150, 600), ('Lamp', 20, 150)
        ],
        'Clothing': [
            ('T-Shirt', 10, 50), ('Jeans', 30, 100), ('Jacket', 50, 300),
            ('Shoes', 40, 200), ('Dress', 30, 200), ('Sweater', 25, 100),
            ('Shorts', 15, 60), ('Hat', 10, 50)
        ],
        'Home & Kitchen': [
            ('Blender', 30, 150), ('Coffee Maker', 40, 200), ('Toaster', 20, 80),
            ('Vacuum', 100, 500), ('Cookware Set', 50, 300), ('Knife Set', 30, 150),
            ('Dinnerware', 40, 200)
        ],
        'Sports': [
            ('Yoga Mat', 15, 80), ('Dumbbells', 20, 200), ('Treadmill', 500, 2000),
            ('Basketball', 15, 50), ('Tennis Racket', 30, 200), ('Bicycle', 200, 1500),
            ('Golf Clubs', 200, 1000)
        ]
    }
    
    products = []
    product_id = 1
    
    while len(products) < n:
        for category, items in categories.items():
            for item_name, min_price, max_price in items:
                if len(products) >= n:
                    break
                    
                # Add variation with size/color/model
                variations = ['', ' Pro', ' Lite', ' Plus', ' Max', ' Mini']
                variation = random.choice(variations)
                name = f"{item_name}{variation}"
                
                price = round(random.uniform(min_price, max_price), 2)
                cost = round(price * random.uniform(0.4, 0.7), 2)  # 30-60% margin
                
                products.append({
                    'product_id': product_id,
                    'name': name,
                    'category': category,
                    'price': price,
                    'cost': cost,
                    'sku': f"SKU-{category[:3].upper()}-{product_id:04d}"
                })
                product_id += 1
                
    return pd.DataFrame(products[:n])


def generate_orders(n: int = 10000, customers: pd.DataFrame = None, 
                   products: pd.DataFrame = None) -> pd.DataFrame:
    """Generate order transaction data with realistic patterns."""
    
    if customers is None:
        customers = generate_customers()
    if products is None:
        products = generate_products()
    
    customer_ids = customers['customer_id'].tolist()
    product_ids = products['product_id'].tolist()
    product_prices = dict(zip(products['product_id'], products['price']))
    
    # Order distribution: more orders recently, weekdays higher
    end_date = datetime.now()
    start_date = end_date - timedelta(days=365)
    
    orders = []
    for i in range(1, n + 1):
        # Random date with recency bias
        days_ago = int(np.random.exponential(scale=90))
        days_ago = min(days_ago, 365)
        order_date = end_date - timedelta(days=days_ago)
        
        # Adjust for hour of day (more orders 10am-8pm)
        hour = random.choices(
            range(24),
            weights=[1,1,1,1,1,2,3,5,7,9,10,10,9,8,9,10,10,9,8,7,5,3,2,1]
        )[0]
        order_date = order_date.replace(hour=hour, minute=random.randint(0, 59))
        
        customer_id = random.choice(customer_ids)
        product_id = random.choice(product_ids)
        
        # Quantity follows power law (most orders are 1-2 items)
        quantity = int(np.random.pareto(2)) + 1
        quantity = min(quantity, 20)
        
        unit_price = product_prices[product_id]
        
        # Some orders have slight price variations (sales, promotions)
        if random.random() < 0.15:  # 15% on sale
            unit_price = round(unit_price * random.uniform(0.8, 0.95), 2)
        
        orders.append({
            'order_id': i,
            'customer_id': customer_id,
            'product_id': product_id,
            'quantity': quantity,
            'unit_price': unit_price,
            'order_date': order_date.strftime('%Y-%m-%d %H:%M:%S'),
            'status': random.choices(
                ['completed', 'shipped', 'processing', 'cancelled'],
                weights=[0.7, 0.15, 0.1, 0.05]
            )[0]
        })
    
    # Add some duplicates for testing (0.5%)
    duplicate_count = int(n * 0.005)
    for _ in range(duplicate_count):
        idx = random.randint(0, len(orders) - 1)
        orders.append(orders[idx].copy())
    
    return pd.DataFrame(orders)


def generate_inventory(products: pd.DataFrame = None) -> pd.DataFrame:
    """Generate current inventory levels for products."""
    
    if products is None:
        products = generate_products()
    
    inventory = []
    for _, product in products.iterrows():
        # Some products low stock, some overstocked
        quantity = int(np.random.exponential(scale=100))
        reorder_point = random.randint(10, 50)
        
        # 10% chance of being out of stock
        if random.random() < 0.1:
            quantity = 0
        
        inventory.append({
            'product_id': product['product_id'],
            'quantity_on_hand': quantity,
            'reorder_point': reorder_point,
            'warehouse_location': f"WH-{random.choice(['A','B','C'])}-{random.randint(1,50):02d}",
            'last_updated': datetime.now() - timedelta(hours=random.randint(0, 72))
        })
    
    return pd.DataFrame(inventory)


def save_all_data(output_dir: Path = Path("data/raw")):
    """Generate and save all sample data files."""
    
    output_dir.mkdir(parents=True, exist_ok=True)
    
    print("Generating sample data...")
    
    # Generate data
    print("  → Generating 1,000 customers...")
    customers = generate_customers(1000)
    
    print("  → Generating 200 products...")
    products = generate_products(200)
    
    print("  → Generating 10,000 orders...")
    orders = generate_orders(10000, customers, products)
    
    print("  → Generating inventory levels...")
    inventory = generate_inventory(products)
    
    # Save to CSV
    customers.to_csv(output_dir / 'customers.csv', index=False)
    products.to_csv(output_dir / 'products.csv', index=False)
    orders.to_csv(output_dir / 'orders.csv', index=False)
    inventory.to_csv(output_dir / 'inventory.csv', index=False)
    
    print(f"\n✓ Data saved to {output_dir}/")
    print(f"  - customers.csv: {len(customers)} rows")
    print(f"  - products.csv: {len(products)} rows")
    print(f"  - orders.csv: {len(orders)} rows")
    print(f"  - inventory.csv: {len(inventory)} rows")
    
    return customers, products, orders, inventory


if __name__ == "__main__":
    save_all_data()
