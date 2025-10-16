from pipeline_engine import DataRecord
from typing import List, Dict, Any
from datetime import datetime


class Order(DataRecord):
    """
    Represents an order in the e-commerce system.
    Extends DataRecord with business logic.
    """
    
    def __init__(self, data: Dict[str, Any]):
        # Extract schema from data keys
        self.order_id: str = data.get("order_id", "")  # Unique order identifier
        self.user_id: str = data.get("user_id", "")
        self.items: List[Dict[str, Any]] = data.get("items", [])  # List of items in the order
        self.total_amount: float = float(data.get("total_amount", 0.0)) # Total order amount
        self.status: str = data.get("status", "pending")  # Order status    
        self.timestamp: str = data.get("timestamp", "")  # ISO format timestamp
        # Call parent __init__
        super().__init__(data, schema=list(data.keys()))
    
    def get_total_items(self) -> int:
        """
        Returns total number of items in the order.
        
        Example:
            order with items: [{"quantity": 2}, {"quantity": 3}]
            should return: 5
        """
        # Sum all quantities from items list 

        sum_quantity = 0
        for item in self.items:
            sum_quantity += item.get("quantity", 0)
        return sum_quantity

    
    def get_product_ids(self) -> List[str]:
        """
        Returns list of all product IDs in this order.
        
        Example:
            items: [{"product_id": "PRD-001"}, {"product_id": "PRD-002"}]
            returns: ["PRD-001", "PRD-002"]
        """
        # Extract product_id from each item and return as a list
        return [item.get("product_id", "") for item in self.items]
            
    
    def is_completed(self) -> bool:
        """Check if order status is 'completed'"""
        #  Check status field
        return self.status.lower() == "completed"
    
        
    
    def get_order_date(self) -> datetime:
        """Parse and return order timestamp as datetime"""
        # Parse timestamp string to datetime object
        
        return datetime.fromisoformat(self.timestamp)
    
    
    def __repr__(self):
        # Return readable representation
        # Example: "Order(ORD-001, total=4999.99, items=1, status=completed)"
        return f"Order({self.order_id}, total={self.total_amount}, items={self.get_total_items()}, status={self.status})"
    

class User(DataRecord):
    """
Represents a user/customer.
"""
    def __init__(self, data: Dict[str, Any]):
            self.user_id: str = data.get("user_id", "")
            self.name: str = data.get("name", "")
            self.email: str = data.get("email", "")
            self.location: Dict[str, str] = data.get("location", {})  # e.g. {"city": "Warsaw", "country": "Poland"}
            self.registration_date: str = data.get("registration_date", "")  # ISO date string
            # Call parent __init__
            super().__init__(data, schema=list(data.keys()))
    def get_user_id(self) -> str:
        """Returns user's unique ID"""
        return self.user_id
    
        
    def get_full_name(self) -> str:
        """Returns user's full name"""
        # Return name field
        return self.name
        
    def get_location(self) -> Dict[str, str]:
        """
        Returns user's location as dict.
        Example:
            Returns: {"city": "Warsaw", "country": "Poland"}
        """
        #  Return location field (it's nested!)
        return self.location
    
    def get_city(self) -> str:
        """Returns just the city name"""
        # Extract city from location
        for key in self.location:
            if key == "city":
                return self.location[key]
    def get_registration_year(self) -> int:
        """Returns year when user registered"""
        # Parse registration_date and extract year
        # Hint: registration_date is string like "2024-01-15"
        return datetime.fromisoformat(self.registration_date).year
    def has_email(self) -> bool:
        """Check if user has a valid email address"""
        # Simple check: email contains "@" and "."
        return "@" in self.email and "." in self.email
    def __repr__(self):
        # "User(USR-001, John Smith, Warsaw)"
        return f"User({self.user_id}, {self.name}, {self.get_city()})"

class Product(DataRecord):
    """
    Represents a product in the catalog.
    """
    
    def __init__(self, data: Dict[str, Any]):
        self.product_id: str = data.get("product_id", "")
        self.name: str = data.get("name", "")
        self.category: str = data.get("category", "")  # e.g. "Electronics"
        self.subcategory: str = data.get("subcategory", "")  # e.g. "Laptops"
        self.price: float = float(data.get("price", 0.0))  #
        self.stock: int = int(data.get("stock", 0))  # Available stock
        super().__init__(data, schema=list(data.keys()))
    
    def get_full_category(self) -> str:
        """
        Returns category path as string.
        
        Example:
            category: "Electronics", subcategory: "Laptops"
            returns: "Electronics/Laptops"
        """
        return f"{self.category}" + r"/" + f"{self.subcategory}"
    
    def is_in_stock(self) -> bool:
        """Check if product has stock > 0"""
        
        return self.stock > 0
    
    def get_price_formatted(self) -> str:
        """
        Returns price as formatted string.
        
        Example:
            price: 4999.99
            returns: "4999.99 PLN"
        """
        return f"{self.price} PLN"
    
    def is_expensive(self, threshold: float = 1000.0) -> bool:
        """Check if product price is above threshold"""
        return self.price > threshold
    
    def __repr__(self):
        # "Product(PRD-001, MacBook Pro, Electronics/Laptops, 4999.99 PLN, stock=5)"
        return f"Product({self.product_id}, {self.name}, {self.get_full_category()}, {self.get_price_formatted()}, stock={self.stock})"
