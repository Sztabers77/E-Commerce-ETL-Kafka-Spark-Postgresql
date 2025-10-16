import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
import os
from dotenv import load_dotenv

load_dotenv()

def create_database_and_tables():
    """Create database and all necessary tables for e-commerce"""
    
    # Connect to PostgreSQL server (default postgres database)
    conn = psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD'),
        database='postgres'
    )
    conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
    cursor = conn.cursor()
    
    # Create database if not exists
    db_name = os.getenv('DB_NAME')
    cursor.execute(f"SELECT 1 FROM pg_database WHERE datname = '{db_name}'")
    if not cursor.fetchone():
        cursor.execute(f"CREATE DATABASE {db_name}")
        print(f"✅ Database '{db_name}' created")
    else:
        print(f"ℹ️  Database '{db_name}' already exists")
    
    cursor.close()
    conn.close()
    
    # Connect to the ecommerce database
    conn = psycopg2.connect(
        host=os.getenv('DB_HOST'),
        port=os.getenv('DB_PORT'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD'),
        database=db_name
    )
    cursor = conn.cursor()
    
    # Create tables
    tables = {
        'users': """
            CREATE TABLE IF NOT EXISTS users (
                user_id VARCHAR(50) PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                email VARCHAR(100) NOT NULL UNIQUE,
                registration_date DATE,
                city VARCHAR(100),
                country VARCHAR(100),
                phone VARCHAR(20),
                customer_segment VARCHAR(50)
            )
        """,
        
        'products': """
            CREATE TABLE IF NOT EXISTS products (
                product_id VARCHAR(50) PRIMARY KEY,
                product_name VARCHAR(200) NOT NULL,
                category VARCHAR(100),
                price DECIMAL(10, 2) NOT NULL,
                stock_quantity INTEGER DEFAULT 0,
                supplier VARCHAR(100),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """,
        
        'orders': """
            CREATE TABLE IF NOT EXISTS orders (
                order_id VARCHAR(50) PRIMARY KEY,
                user_id VARCHAR(50) REFERENCES users(user_id),
                order_date TIMESTAMP NOT NULL,
                total_amount DECIMAL(10, 2) NOT NULL,
                status VARCHAR(50) NOT NULL,
                payment_method VARCHAR(50),
                shipping_address TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """,
        
        'order_items': """
            CREATE TABLE IF NOT EXISTS order_items (
                order_item_id SERIAL PRIMARY KEY,
                order_id VARCHAR(50) REFERENCES orders(order_id),
                product_id VARCHAR(50) REFERENCES products(product_id),
                quantity INTEGER NOT NULL,
                unit_price DECIMAL(10, 2) NOT NULL,
                subtotal DECIMAL(10, 2) NOT NULL,
                discount DECIMAL(10, 2) DEFAULT 0
            )
        """,
        
        'order_metrics': """
            CREATE TABLE IF NOT EXISTS order_metrics (
                metric_id SERIAL PRIMARY KEY,
                metric_date DATE NOT NULL,
                total_orders INTEGER,
                total_revenue DECIMAL(12, 2),
                avg_order_value DECIMAL(10, 2),
                top_product VARCHAR(50),
                top_category VARCHAR(100),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(metric_date)
            )
        """
    }
    
    # Create each table
    for table_name, create_sql in tables.items():
        cursor.execute(create_sql)
        print(f"✅ Table '{table_name}' created/verified")
    
    # Create indexes
    indexes = [
        "CREATE INDEX IF NOT EXISTS idx_orders_user_id ON orders(user_id)",
        "CREATE INDEX IF NOT EXISTS idx_orders_date ON orders(order_date)",
        "CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status)",
        "CREATE INDEX IF NOT EXISTS idx_order_items_order_id ON order_items(order_id)",
        "CREATE INDEX IF NOT EXISTS idx_order_items_product_id ON order_items(product_id)",
        "CREATE INDEX IF NOT EXISTS idx_products_category ON products(category)",
    ]
    
    for idx_sql in indexes:
        cursor.execute(idx_sql)
    print("✅ Indexes created")
    
    conn.commit()
    cursor.close()
    conn.close()
    
    print("\n" + "="*60)
    print("✅ DATABASE SETUP COMPLETED!")
    print("="*60)
    print(f"\nDatabase: {db_name}")
    print(f"Host: {os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}")
    print(f"Tables created: {', '.join(tables.keys())}")

if __name__ == "__main__":
    create_database_and_tables()