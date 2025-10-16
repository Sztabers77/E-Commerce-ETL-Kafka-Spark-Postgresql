"""
Stream processors for data transformations.
CS 61A Concept: Higher-Order Functions and Data Streams
"""

from typing import Dict, List, Any, Callable
from pipeline_engine import DataStream
from models import Order, User, Product


class OrderProcessor:
    """
    Processes orders using DataStream (map/filter/reduce).
    CS 61A Concept: Higher-order functions for data transformation.
    """
    
    def __init__(self, orders: List[Dict[str, Any]]):
        """
        Initialize with list of order dictionaries.
        
        Args:
            orders: List of order dictionaries
        """
        self.stream = DataStream(orders)
    
    def calculate_order_values(self) -> 'OrderProcessor':
        """
        Adds calculated fields to each order.
        
        Adds:
        - 'total_items': total quantity of items
        - 'average_item_price': total / number of items
        
        CS 61A: Map transformation
        
        Returns:
            Self for chaining
        """
        
        def add_fields(order):
            items = order.get("items", [])
            total_items = sum(item.get("quantity", 0) for item in items)
            total_price = sum(item.get("quantity", 0) * item.get("price", 0.0) for item in items)
            average_item_price = (total_price / total_items) if total_items > 0 else 0.0
            order["total_items"] = total_items
            order["average_item_price"] = average_item_price
            return order

        self.stream = self.stream.map(add_fields)
        return self 
        
    
    def filter_completed_orders(self) -> 'OrderProcessor':
        """
        Filters to only completed orders.
        
        CS 61A: Filter transformation
        
        Returns:
            Self for chaining
        """
        
        self.stream = self.stream.filter(lambda order: order.get("status", "").lower() == "completed")
        return self
    
    def filter_high_value(self, threshold: float = 1000.0) -> 'OrderProcessor':
        """
        Filters to orders above threshold.
        
        Args:
            threshold: Minimum order total
            
        Returns:
            Self for chaining
        """
        
        self.stream = self.stream.filter(lambda order: order.get("total", 0.0) > threshold)
        return self
    
    def enrich_with_user_data(self, users: List[Dict[str, Any]]) -> 'OrderProcessor':
        """
        Enriches orders with user information.
        
        CS 61A: Map with external data
        
        Args:
            users: List of user dictionaries
            
        Returns:
            Self for chaining
        """
        
        def enrich_order(order):
            user_id = order.get("user_id", "")
            user_info = next((user for user in users if user.get("user_id") == user_id), {})
            
            enriched = order.copy()
            enriched['user_email'] = user_info.get('email', '')
            enriched['user_name'] = user_info.get('name', '')

            location = user_info.get('location', {})
            if isinstance(location, dict):
                enriched['user_city'] = location.get('city', '')
                enriched['user_country'] = location.get('country', '')

            return enriched
                        
        self.stream = self.stream.map(enrich_order)
        return self

          
    
    def group_by_user(self) -> Dict[str, List[Dict[str, Any]]]:
        """
        Groups orders by user_id.
        
        CS 61A: Reduce/group_by pattern
        
        Returns:
            Dictionary mapping user_id to list of orders
        """
        
        return self.stream.group_by(lambda order: order.get("user_id", ""))
    
    def calculate_user_totals(self) -> Dict[str, float]:
        """
        Calculates total spending per user.
        
        CS 61A: Reduce pattern
        
        Returns:
            Dictionary mapping user_id to total spending
        """
        
        grouped = self.group_by_user()
        user_totals = {}
        for user_id, orders in grouped.items():
            total = sum(order.get("total", 0.0) for order in orders)
            user_totals[user_id] = total
        return user_totals
    
    def collect(self) -> List[Dict[str, Any]]:
        """Returns the processed data as list"""
        return self.stream.collect()


class ProductProcessor:
    """
    Processes products using DataStream.
    """
    
    def __init__(self, products: List[Dict[str, Any]]):
        """Initialize with list of product dictionaries"""
        self.stream = DataStream(products)
    
    def calculate_popularity(self, orders: List[Dict[str, Any]]) -> 'ProductProcessor':
        """
        Adds 'times_ordered' field to each product.
        
        CS 61A: Map with counting
        
        Args:
            orders: List of order dictionaries
            
        Returns:
            Self for chaining
        """
        
        product_count = {}
        for order in orders:
            for item in order.get("items", []):
                product_id = item.get("product_id", "")
                product_count[product_id] = product_count.get(product_id, 0) + 1
                
        def add_popularity(product):
            product_id = product.get("product_id", "")
            product["times_ordered"] = product_count.get(product_id, 0)
            return product
        
        self.stream = self.stream.map(add_popularity)
        return self

    
    def filter_in_stock(self) -> 'ProductProcessor':
        """
        Filters to products with stock > 0.
        
        Returns:
            Self for chaining
        """
       
        self.stream = self.stream.filter(lambda product: product.get("stock", 0) > 0)
        return self
    
    def filter_by_category(self, category: str) -> 'ProductProcessor':
        """
        Filters to products in specified category.
        
        Args:
            category: Category name (e.g. "Electronics")
            
        Returns:
            Self for chaining
        """
       
        self.stream =  self.stream.filter(lambda product: product.get("category", "").lower() == category.lower())
        return self
    
    def group_by_category(self) -> Dict[str, List[Dict[str, Any]]]:
        """
        Groups products by category.
        
        Returns:
            Dictionary mapping category to list of products
        """
        #
        return self.stream.group_by(lambda product: product.get("category", ""))
        
    
    def calculate_average_price_by_category(self) -> Dict[str, float]:
        """
        Calculates average price per category.
        
        CS 61A: Reduce pattern
        
        Returns:
            Dictionary mapping category to average price
        """
        
        grouped_by_cat = self.group_by_category()
        avg_price_by_cat = {}  
        for category, products in grouped_by_cat.items():
            total_price = sum(product.get("price", 0.0) for product in products)
            avg_price = total_price / len(products) if products else 0.0
            avg_price_by_cat[category] = avg_price
        return avg_price_by_cat
    
    def sort_by_price(self, descending: bool = True) -> 'ProductProcessor':
        """
        Sorts products by price.
        
        Args:
            descending: If True, highest price first
            
        Returns:
            Self for chaining
        """
        
        sorted_data = sorted(self.stream.data, key=lambda x: x.get("price", 0.0), reverse=descending)
        self.stream = self.stream(sorted_data)
        return self
    
    def collect(self) -> List[Dict[str, Any]]:
        """Returns the processed data as list"""
        return self.stream.collect()