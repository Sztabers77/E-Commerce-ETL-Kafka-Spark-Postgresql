"""
Daily Analytics Pipeline
Generates daily sales reports

CS 61A Concepts:
- Higher-order functions (map/filter/reduce)
- Function composition
- Data abstraction
"""

import json
from typing import Dict, List, Any
from datetime import datetime
import sys
import os

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from pipeline_engine import ETLPipeline, DataStream
from models import Order, User, Product
from parsers import flatten_order, enrich_order_with_user
from processors import OrderProcessor, ProductProcessor


class DailyAnalyticsPipeline:
    """
    Daily analytics pipeline for e-commerce data.
    
    Generates:
    - Top 10 products by quantity and revenue
    - Revenue by category
    - Orders per hour
    - Average order value
    """
    
    def __init__(self, orders_file: str, users_file: str, products_file: str):
        """
        Initialize pipeline with data files.
        
        Args:
            orders_file: Path to orders JSONL file
            users_file: Path to users JSONL file
            products_file: Path to products JSONL file
        """
        self.orders_file = orders_file
        self.users_file = users_file
        self.products_file = products_file
        self.report = {}

    def load_jsonl(self, file_path: str) -> List[Dict[str, Any]]:
        """
        Load JSONL file into list of dictionaries.
        
        Args:
            file_path: Path to JSONL file
            
        Returns:
            List of dictionaries
        """
        data = []
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    if line.strip():
                        data.append(json.loads(line))
            return data
        except FileNotFoundError:
            print(f"Error: File not found - {file_path}")
            return []
    
    def load_data(self) -> tuple:
        """
        Load data from JSONL files.
        
        Returns:
            Tuple of (orders, users, products) lists
        """
        # TODO: Implement data loading
        # Hint: Read each line, parse JSON
        orders = self.load_jsonl(self.orders_file)
        users = self.load_jsonl(self.users_file)
        products = self.load_jsonl(self.products_file)
        return orders, users, products
    
    def calculate_top_products(self, orders: List[Dict]) -> List[Dict]:
        """
        Calculate top 10 products by quantity and revenue.
        
        CS 61A: Map/Reduce pattern
        
        Args:
            orders: List of order dictionaries
            
        Returns:
            List of products with stats, sorted by revenue
        """
        # TODO: 
        # 1. Flatten orders to get item-level data
        # 2. Group by product_id
        # 3. Calculate total quantity and revenue per product
        # 4. Sort by revenue, take top 10
        flattened_items = []
        for order in orders:
            flattened_items.extend(flatten_order(order))
      
        
        product_stats = {}
        for item in flattened_items:
            product_id = item.get("product_id", "")
            if product_id not in product_stats:
                product_stats[product_id] = {
                    "product_id": product_id,
                    "total_quantity": 0,
                    "revenue": 0.0
                }
            total_quantity = sum(item.get('quantity', 0) for item in flattened_items if item.get('product_id') == product_id)
            total_revenue = sum(item.get('quantity', 0) * item.get('price', 0.0) for item in flattened_items if item.get('product_id') == product_id)
            product_stats[product_id]['total_quantity'] = total_quantity
            product_stats[product_id] = {
                "product_id": product_id,
                "total_quantity": total_quantity,
                "revenue": total_revenue
                    }
        # Sort products by revenue
            
            top_products = sorted(product_stats.values(), key=lambda x: x['revenue'], reverse=True)[:10]
        return top_products
    
    def calculate_revenue_by_category(self, orders: List[Dict], 
                                     products: List[Dict]) -> Dict[str, float]:
        """
        Calculate total revenue per category.
        
        CS 61A: Join + Group + Reduce
        
        Args:
            orders: List of orders
            products: List of products
            
        Returns:
            Dictionary mapping category to revenue
        """
        # TODO:
        # 1. Flatten orders to item level
        # 2. Join with products to get category
        # 3. Group by category
        # 4. Sum revenue per category
        flattened_items = []
        for order in orders:
            flattened_items.extend(flatten_order(order))
        enriched_items = []
        for item in flattened_items:
            enriched_items.append(enrich_order_with_user(item, products))   
        grouped_by_cat = {}
        for item in enriched_items:
            category = item.get("category", "Unknown")
            revenue = item.get("price", 0.0) * item.get("quantity", 0)
            if category not in grouped_by_cat:
                grouped_by_cat[category] = 0.0
            grouped_by_cat[category] += revenue 
        return grouped_by_cat
    
    def calculate_orders_per_hour(self, orders: List[Dict]) -> Dict[int, int]:
        """
        Calculate number of orders per hour of day.
        
        Args:
            orders: List of orders
            
        Returns:
            Dictionary mapping hour (0-23) to order count
        """
        # TODO:
        # 1. Extract hour from timestamp
        # 2. Count orders per hour
        orders_per_hour = {}
        for order in orders:
            timestamp = order.get("timestamp", "")
            if timestamp:
                hour = datetime.fromisoformat(timestamp).hour
                orders_per_hour[hour] = orders_per_hour.get(hour, 0) + 1
        return orders_per_hour
    
    
    def calculate_metrics(self, orders: List[Dict]) -> Dict[str, Any]:
        """
        Calculate basic metrics.
        
        Returns:
            Dictionary with metrics:
            - total_orders
            - total_revenue
            - average_order_value
            - completed_orders
        """
        # TODO: Calculate basic stats using OrderProcessor
        processor = OrderProcessor(orders)
        total_orders = len(orders)  
        total_revenue = sum(order.get("total", 0.0) for order in orders)
        average_order_value = (total_revenue / total_orders) if total_orders > 0 else 0.0
        completed_orders = len(processor.filter_completed_orders().collect())   
        return {
            "total_orders": total_orders,
            "total_revenue": total_revenue,
            "average_order_value": average_order_value,
            "completed_orders": completed_orders
        }
    
    def run(self) -> Dict[str, Any]:
        """
        Run the complete daily analytics pipeline.
        
        Returns:
            Complete analytics report as dictionary
        """
        print("="*60)
        print("RUNNING DAILY ANALYTICS PIPELINE")
        print("="*60)
        
        # Step 1: Load data
        print("\n1. Loading data...")
        orders, users, products = self.load_data()
        print(f"   Loaded {len(orders)} orders, {len(users)} users, {len(products)} products")
        
        # Step 2: Calculate top products
        print("\n2. Calculating top products...")
        top_products = self.calculate_top_products(orders)
        self.report['top_products'] = top_products[:10]
        print(f"   Found {len(top_products)} products")
        
        # Step 3: Revenue by category
        print("\n3. Calculating revenue by category...")
        revenue_by_cat = self.calculate_revenue_by_category(orders, products)
        self.report['revenue_by_category'] = revenue_by_cat
        print(f"   Analyzed {len(revenue_by_cat)} categories")
        
        # Step 4: Orders per hour
        print("\n4. Calculating orders per hour...")
        orders_per_hour = self.calculate_orders_per_hour(orders)
        self.report['orders_per_hour'] = orders_per_hour
        
        # Step 5: Overall metrics
        print("\n5. Calculating overall metrics...")
        metrics = self.calculate_metrics(orders)
        self.report['metrics'] = metrics
        
        # Add metadata
        self.report['generated_at'] = datetime.now().isoformat()
        self.report['period'] = 'daily'
        
        print("\n" + "="*60)
        print("PIPELINE COMPLETED!")
        print("="*60)
        
        return self.report
    
    def save_report(self, output_file: str):
        """
        Save report to JSON file.
        
        Args:
            output_file: Path to output file
        """
        with open(output_file, 'w') as f:
            json.dump(self.report, f, indent=2)
        print(f"\nReport saved to: {output_file}")


def main():
    """Run the daily analytics pipeline"""
    # Initialize pipeline
    pipeline = DailyAnalyticsPipeline(
        orders_file='data/orders.jsonl',
        users_file='data/users.jsonl',
        products_file='data/products.jsonl'
    )
    
    # Run pipeline
    report = pipeline.run()
    
    # Save report
    pipeline.save_report('output/daily_report.json')
    
    # Print summary
    print("\n" + "="*60)
    print("DAILY REPORT SUMMARY")
    print("="*60)
    print(f"\nTotal Orders: {report['metrics']['total_orders']}")
    print(f"Total Revenue: ${report['metrics']['total_revenue']:.2f}")
    print(f"Average Order Value: ${report['metrics']['average_order_value']:.2f}")
    
    print("\nTop 5 Products:")
    for i, product in enumerate(report['top_products'][:5], 1):
        print(f"  {i}. Product {product['product_id']}: ${product['revenue']:.2f}")
    
    print("\nRevenue by Category:")
    for category, revenue in report['revenue_by_category'].items():
        print(f"  {category}: ${revenue:.2f}")


if __name__ == "__main__":
    main()