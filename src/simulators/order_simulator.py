"""
Order Simulator for Real-time Order Generation
Generates realistic orders and sends to Kafka
"""

import json
import random
import time
from datetime import datetime, timedelta
from faker import Faker
import os
import sys
from dotenv import load_dotenv

# Add parent directory to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

# Now import from kafka folder
from kafka.kafka_producer import OrderProducer

load_dotenv()
fake = Faker()

class OrderSimulator:
    def __init__(self):
        """Initialize order simulator with realistic e-commerce data"""
        self.producer = OrderProducer()
        self.users = self._load_users()
        self.products = self._load_products()
        self.order_counter = 1000
        
        # Order status probabilities
        self.status_weights = {
            'pending': 0.3,
            'confirmed': 0.5,
            'shipped': 0.15,
            'delivered': 0.04,
            'cancelled': 0.01
        }
        
        # Payment methods
        self.payment_methods = ['credit_card', 'debit_card', 'paypal', 'bank_transfer', 'cash_on_delivery']
    
    def _load_users(self):
        """Load users from JSONL file"""
        try:
            users = []
            with open('data/users.jsonl', 'r', encoding='utf-8') as f:
                for line in f:
                    if line.strip():
                        users.append(json.loads(line))
            return users
        except FileNotFoundError:
            print("⚠️  users.jsonl not found, generating sample users")
            return self._generate_sample_users()
    
    def _load_products(self):
        """Load products from JSONL file"""
        try:
            products = []
            with open('data/products.jsonl', 'r', encoding='utf-8') as f:
                for line in f:
                    if line.strip():
                        products.append(json.loads(line))
            return products
        except FileNotFoundError:
            print("⚠️  products.jsonl not found, generating sample products")
            return self._generate_sample_products()
    
    def _generate_sample_users(self, count=100):
        """Generate sample users if file not found"""
        return [
            {
                'user_id': f'U{str(i).zfill(5)}',
                'name': fake.name(),
                'email': fake.email(),
                'city': fake.city()
            }
            for i in range(1, count + 1)
        ]
    
    def _generate_sample_products(self, count=50):
        """Generate sample products if file not found"""
        categories = ['Electronics', 'Clothing', 'Home & Garden', 'Books', 'Sports', 'Toys']
        return [
            {
                'product_id': f'P{str(i).zfill(5)}',
                'product_name': fake.catch_phrase(),
                'category': random.choice(categories),
                'price': round(random.uniform(9.99, 999.99), 2)
            }
            for i in range(1, count + 1)
        ]
    
    def generate_order(self):
        """Generate a realistic order"""
        self.order_counter += 1
        order_id = f'ORD-{str(self.order_counter).zfill(8)}'
        
        # Select random user
        user = random.choice(self.users)
        
        # Generate order items (1-5 items per order)
        num_items = random.choices([1, 2, 3, 4, 5], weights=[0.4, 0.3, 0.2, 0.07, 0.03])[0]
        selected_products = random.sample(self.products, num_items)
        
        items = []
        total_amount = 0
        
        for product in selected_products:
            quantity = random.randint(1, 3)
            unit_price = product['price']
            discount = round(random.uniform(0, unit_price * 0.2), 2) if random.random() < 0.2 else 0
            subtotal = round((unit_price * quantity) - discount, 2)
            
            items.append({
                'product_id': product['product_id'],
                'product_name': product.get('product_name', 'Unknown'),
                'quantity': quantity,
                'unit_price': unit_price,
                'discount': discount,
                'subtotal': subtotal
            })
            
            total_amount += subtotal
        
        # Select status based on weights
        status = random.choices(
            list(self.status_weights.keys()),
            weights=list(self.status_weights.values())
        )[0]
        
        # Generate order timestamp (random time within last 24 hours)
        order_date = datetime.now() - timedelta(
            hours=random.randint(0, 24),
            minutes=random.randint(0, 59)
        )
        
        order = {
            'order_id': order_id,
            'user_id': user['user_id'],
            'user_name': user['name'],
            'user_email': user['email'],
            'order_date': order_date.isoformat(),
            'total_amount': round(total_amount, 2),
            'status': status,
            'payment_method': random.choice(self.payment_methods),
            'shipping_address': f"{fake.street_address()}, {user.get('city', fake.city())}",
            'items': items,
            'created_at': datetime.now().isoformat()
        }
        
        return order
    
    def simulate_orders(self, duration_minutes=None, orders_per_minute=None):
        """
        Simulate continuous order generation
        
        Args:
            duration_minutes: How long to run (None for infinite)
            orders_per_minute: Rate of order generation
        """
        duration = duration_minutes or int(os.getenv('SIMULATOR_DURATION_MINUTES', 60))
        rate = orders_per_minute or int(os.getenv('ORDERS_PER_MINUTE', 10))
        
        print("="*60)
        print("🚀 ORDER SIMULATOR STARTED")
        print("="*60)
        print(f"Duration: {duration} minutes")
        print(f"Rate: {rate} orders/minute")
        print(f"Target topic: {os.getenv('KAFKA_ORDERS_TOPIC')}")
        print("="*60)
        
        start_time = time.time()
        end_time = start_time + (duration * 60) if duration else None
        order_count = 0
        
        try:
            while True:
                if end_time and time.time() >= end_time:
                    break
                
                # Generate and send order
                order = self.generate_order()
                success = self.producer.send_order(order)
                
                if success:
                    order_count += 1
                    print(f"📦 Order #{order_count}: {order['order_id']} | "
                          f"User: {order['user_id']} | "
                          f"Amount: ${order['total_amount']:.2f} | "
                          f"Status: {order['status']}")
                
                # Wait before next order (randomize slightly)
                wait_time = (60 / rate) * random.uniform(0.8, 1.2)
                time.sleep(wait_time)
                
        except KeyboardInterrupt:
            print("\n⏸️  Simulator stopped by user")
        finally:
            elapsed = (time.time() - start_time) / 60
            print("\n" + "="*60)
            print("📊 SIMULATION SUMMARY")
            print("="*60)
            print(f"Total orders generated: {order_count}")
            print(f"Elapsed time: {elapsed:.2f} minutes")
            print(f"Average rate: {order_count/elapsed:.2f} orders/minute")
            print("="*60)
            self.producer.close()

if __name__ == "__main__":
    simulator = OrderSimulator()
    
    # Run with custom parameters or use .env defaults
    simulator.simulate_orders()