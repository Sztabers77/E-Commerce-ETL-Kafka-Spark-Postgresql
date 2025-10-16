"""
Data parsers for nested structures.
CS 61A Concept: Recursion (Chapter 1.7)
"""

from typing import Dict, List, Any
from pipeline_engine import flatten_nested_data


def flatten_order(order_dict: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Flattens order with multiple items into separate records.
    
    CS 61A Concept: Tree recursion - processing nested structures
    
    Example:
        Input:
        {
            'order_id': 'ORD-001',
            'user_id': 'USR-001',
            'items': [
                {'product_id': 'PRD-001', 'quantity': 2, 'price': 99.99},
                {'product_id': 'PRD-002', 'quantity': 1, 'price': 49.99}
            ],
            'total': 249.97,
            'timestamp': '2025-10-01T10:30:00',
            'status': 'completed'
        }
        
        Output:
        [
            {
                'order_id': 'ORD-001',
                'user_id': 'USR-001',
                'product_id': 'PRD-001',
                'quantity': 2,
                'price': 99.99,
                'order_total': 249.97,
                'timestamp': '2025-10-01T10:30:00',
                'status': 'completed'
            },
            {
                'order_id': 'ORD-001',
                'user_id': 'USR-001',
                'product_id': 'PRD-002',
                'quantity': 1,
                'price': 49.99,
                'order_total': 249.97,
                'timestamp': '2025-10-01T10:30:00',
                'status': 'completed'
            }
        ]
    
    Args:
        order_dict: Order dictionary with nested items
        
    Returns:
        List of flattened records, one per item
    """
    # TODO: Implement this function
    # Hints:
    # 1. Extract order-level fields (order_id, user_id, total, timestamp, status)
    
    # 2. Extract items list

    # 3. For each item, create a new record combining order data + item data
    # 4. Return list of all records
    extracted_fields = []
    items = order_dict['items']

    for item in items:
        record = {
            'order_id': order_dict['order_id'],
            'user_id': order_dict['user_id'],
            'product_id': item['product_id'],
            'quantity': item['quantity'],
            'price': item['price'],
            'order_total': order_dict['total'],
            'timestamp': order_dict['timestamp'],
            'status': order_dict['status']
        }
        extracted_fields.append(record)

    return extracted_fields
         


def extract_nested_categories(products: List[Dict[str, Any]]) -> Dict[str, List[str]]:
    """
    Recursively extracts category hierarchy from products.
    
    CS 61A Concept: Recursion with accumulation
    
    Example:
        Input:
        [
            {'category': 'Electronics', 'subcategory': 'Laptops'},
            {'category': 'Electronics', 'subcategory': 'Phones'},
            {'category': 'Fashion', 'subcategory': 'Shoes'}
        ]
        
        Output:
        {
            'Electronics': ['Laptops', 'Phones'],
            'Fashion': ['Shoes']
        }
    
    Args:
        products: List of product dictionaries
        
    Returns:
        Dictionary mapping categories to lists of subcategories
    """
    # TODO: Implement this function
    # Hints:
    # 1. Create empty result dictionary
    # 2. For each product, extract category and subcategory
    # 3. If category not in result, create new list
    # 4. Add subcategory to list (avoid duplicates)
    # 5. Return result
    category_map: Dict[str, List[str]] = {}
    for product in products:
        category = product.get("category", "")
        subcategory = product.get("subcategory", "")
        if category and subcategory:
            if category not in category_map:
                category_map[category] = []
            if subcategory not in category_map[category]:
                category_map[category].append(subcategory)
    return category_map

def parse_order_items(order: Dict[str, Any]) -> int:
    """
    Recursively counts total items in an order.
    
    CS 61A Concept: Simple recursion
    
    Example:
        Input: {'items': [{'quantity': 2}, {'quantity': 3}]}
        Output: 5
    
    Args:
        order: Order dictionary
        
    Returns:
        Total number of items
    """
    # TODO: Implement this function
    # Hint: Sum all 'quantity' values from items list
    total_items = 0
    for item in order.get("items", []):
        total_items += item.get("quantity", 0)
    return total_items


def enrich_order_with_user(order: Dict[str, Any], users: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Enriches order with user information.
    
    Example:
        Order: {'order_id': 'ORD-001', 'user_id': 'USR-001'}
        Users: [{'user_id': 'USR-001', 'name': 'John', 'city': 'Warsaw'}]
        
        Output: {
            'order_id': 'ORD-001',
            'user_id': 'USR-001',
            'user_name': 'John',
            'user_city': 'Warsaw'
        }
    
    Args:
        order: Order dictionary
        users: List of user dictionaries
        
    Returns:
        Enriched order with user fields
    """
    # TODO: Implement this function
    # Hints:
    # 1. Find user with matching user_id
    # 2. Create copy of order
    # 3. Add user fields with 'user_' prefix
    # 4. Return enriched order
    user_id = order.get("user_id", "")
    user_info = next((user for user in users if user.get("user_id") == user_id), {})
    enriched_order = order.copy()
    for key, value in user_info.items():
        if key != 'user_id':  # Avoid duplicating user_id
            enriched_order[f"user_{key}"] = value
    return enriched_order
    