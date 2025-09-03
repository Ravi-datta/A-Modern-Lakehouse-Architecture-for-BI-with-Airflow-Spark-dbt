"""
Sample Data Generator for Sales Lakehouse
Generates realistic sample data for testing
"""

import pandas as pd
import numpy as np
import json
import os
from datetime import datetime, timedelta
import uuid

def generate_web_sales_data(num_records=1000):
    """Generate sample web sales data"""
    np.random.seed(42)
    
    # Generate customer IDs
    customer_ids = [str(uuid.uuid4()) for _ in range(100)]
    
    # Generate product IDs
    product_ids = [str(uuid.uuid4()) for _ in range(50)]
    
    # Generate timestamps
    end_date = datetime.now()
    start_date = end_date - timedelta(days=30)
    timestamps = pd.date_range(start=start_date, end=end_date, periods=num_records)
    
    # Generate sales data
    data = {
        'sale_id': [str(uuid.uuid4()) for _ in range(num_records)],
        'customer_id': np.random.choice(customer_ids, num_records),
        'product_id': np.random.choice(product_ids, num_records),
        'amount': np.random.uniform(10, 500, num_records).round(2),
        'sale_timestamp': timestamps,
        'channel': 'web'
    }
    
    return pd.DataFrame(data)

def generate_store_sales_data(num_records=800):
    """Generate sample store sales data"""
    np.random.seed(42)
    
    # Generate customer IDs
    customer_ids = [str(uuid.uuid4()) for _ in range(80)]
    
    # Generate product IDs
    product_ids = [str(uuid.uuid4()) for _ in range(40)]
    
    # Generate timestamps
    end_date = datetime.now()
    start_date = end_date - timedelta(days=30)
    timestamps = pd.date_range(start=start_date, end=end_date, periods=num_records)
    
    # Generate sales data
    data = {
        'sale_id': [str(uuid.uuid4()) for _ in range(num_records)],
        'customer_id': np.random.choice(customer_ids, num_records),
        'product_id': np.random.choice(product_ids, num_records),
        'amount': np.random.uniform(15, 600, num_records).round(2),
        'sale_timestamp': timestamps,
        'channel': 'store'
    }
    
    return pd.DataFrame(data)

def generate_product_data(num_products=50):
    """Generate sample product data"""
    np.random.seed(42)
    
    categories = ['electronics', 'clothing', 'books', 'home', 'sports', 'beauty']
    
    data = {
        'product_id': [str(uuid.uuid4()) for _ in range(num_products)],
        'name': [f'Product_{i}' for i in range(num_products)],
        'category': np.random.choice(categories, num_products),
        'price': np.random.uniform(10, 1000, num_products).round(2),
        'active': np.random.choice([True, False], num_products, p=[0.8, 0.2])
    }
    
    return pd.DataFrame(data)

def generate_customer_data(num_customers=100):
    """Generate sample customer data"""
    np.random.seed(42)
    
    first_names = ['John', 'Jane', 'Mike', 'Sarah', 'David', 'Lisa', 'Tom', 'Emma']
    last_names = ['Smith', 'Johnson', 'Williams', 'Brown', 'Jones', 'Garcia', 'Miller']
    email_providers = ['gmail.com', 'yahoo.com', 'outlook.com', 'hotmail.com']
    
    data = {
        'customer_id': [str(uuid.uuid4()) for _ in range(num_customers)],
        'email': [
            f"{np.random.choice(first_names).lower()}{np.random.randint(1, 999)}@{np.random.choice(email_providers)}"
            for _ in range(num_customers)
        ],
        'first_name': np.random.choice(first_names, num_customers),
        'last_name': np.random.choice(last_names, num_customers),
        'total_spend': np.random.uniform(100, 5000, num_customers).round(2)
    }
    
    return pd.DataFrame(data)

def generate_marketing_spend_data(num_records=100):
    """Generate sample marketing spend data"""
    np.random.seed(42)
    
    channels = ['google_ads', 'facebook_ads', 'email', 'social_media', 'tv']
    
    end_date = datetime.now()
    start_date = end_date - timedelta(days=30)
    dates = pd.date_range(start=start_date, end=end_date, periods=num_records)
    
    data = {
        'date': dates,
        'channel': np.random.choice(channels, num_records),
        'spend_amount': np.random.uniform(100, 5000, num_records).round(2),
        'impressions': np.random.randint(1000, 100000, num_records),
        'clicks': np.random.randint(50, 5000, num_records),
        'conversions': np.random.randint(5, 500, num_records)
    }
    
    return pd.DataFrame(data)

def create_directories():
    """Create necessary directories"""
    directories = [
        'data/raw',
        'data/bronze',
        'data/silver',
        'data/gold',
        'data/processed',
        'logs'
    ]
    
    for directory in directories:
        os.makedirs(directory, exist_ok=True)

def save_sample_data():
    """Generate and save all sample data"""
    print("Generating sample data...")
    
    # Create directories
    create_directories()
    
    # Generate data
    today = datetime.now().strftime('%Y-%m-%d')
    
    # Web sales data
    web_sales = generate_web_sales_data(1000)
    web_sales.to_csv(f'data/raw/web_sales_{today}.csv', index=False)
    print(f"Generated web sales data: {len(web_sales)} records")
    
    # Store sales data
    store_sales = generate_store_sales_data(800)
    store_sales.to_csv(f'data/raw/store_sales_{today}.csv', index=False)
    print(f"Generated store sales data: {len(store_sales)} records")
    
    # Product data
    products = generate_product_data(50)
    products.to_csv(f'data/raw/products_{today}.csv', index=False)
    print(f"Generated product data: {len(products)} records")
    
    # Customer data
    customers = generate_customer_data(100)
    customers.to_csv(f'data/raw/customers_{today}.csv', index=False)
    print(f"Generated customer data: {len(customers)} records")
    
    # Marketing spend data
    marketing_spend = generate_marketing_spend_data(100)
    marketing_spend.to_json(f'data/raw/marketing_spend_{today}.json', orient='records')
    print(f"Generated marketing spend data: {len(marketing_spend)} records")
    
    print("Sample data generation complete!")

if __name__ == "__main__":
    save_sample_data()
