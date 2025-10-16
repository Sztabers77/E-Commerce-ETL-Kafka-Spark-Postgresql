"""
Tests for data parsers
"""
import sys
sys.path.insert(0, 'src')

from parsers import (
    flatten_order,
    extract_nested_categories,
    parse_order_items,
    enrich_order_with_user
)


def test_flatten_order():
    """Test order flattening"""
    print("\n🔍 Testing flatten_order...")
    
    order = {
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
    
    result = flatten_order(order)
    
    assert len(result) == 2, f"Should have 2 records, got {len(result)}"
    assert result[0]['product_id'] == 'PRD-001', "First record product_id mismatch"
    assert result[0]['quantity'] == 2, "First record quantity mismatch"
    assert result[0]['order_id'] == 'ORD-001', "order_id should be preserved"
    assert result[1]['product_id'] == 'PRD-002', "Second record product_id mismatch"
    
    print("  ✅ flatten_order works correctly!")
    print(f"  Flattened {len(order['items'])} items into {len(result)} records")


def test_extract_categories():
    """Test category extraction"""
    print("\n🔍 Testing extract_nested_categories...")
    
    products = [
        {'category': 'Electronics', 'subcategory': 'Laptops'},
        {'category': 'Electronics', 'subcategory': 'Phones'},
        {'category': 'Electronics', 'subcategory': 'Laptops'},  # Duplicate
        {'category': 'Fashion', 'subcategory': 'Shoes'}
    ]
    
    result = extract_nested_categories(products)
    
    assert 'Electronics' in result, "Electronics category missing"
    assert 'Fashion' in result, "Fashion category missing"
    assert len(result['Electronics']) == 2, "Should have 2 unique subcategories in Electronics"
    assert 'Laptops' in result['Electronics'], "Laptops subcategory missing"
    assert 'Phones' in result['Electronics'], "Phones subcategory missing"
    
    print("  ✅ extract_nested_categories works correctly!")
    print(f"  Extracted {len(result)} categories")


def test_parse_order_items():
    """Test item counting"""
    print("\n🔍 Testing parse_order_items...")
    
    order = {
        'items': [
            {'quantity': 2},
            {'quantity': 3},
            {'quantity': 1}
        ]
    }
    
    result = parse_order_items(order)
    
    assert result == 6, f"Should be 6 items, got {result}"
    
    print("  ✅ parse_order_items works correctly!")
    print(f"  Total items: {result}")


def test_enrich_order():
    """Test order enrichment"""
    print("\n🔍 Testing enrich_order_with_user...")
    
    order = {
        'order_id': 'ORD-001',
        'user_id': 'USR-001',
        'total': 100.0
    }
    
    users = [
        {'user_id': 'USR-001', 'name': 'John Smith', 'location': {'city': 'Warsaw'}},
        {'user_id': 'USR-002', 'name': 'Jane Doe', 'location': {'city': 'Krakow'}}
    ]
    
    result = enrich_order_with_user(order, users)
    
    assert 'user_name' in result, "user_name field missing"
    assert result['user_name'] == 'John Smith', "user_name mismatch"
    assert result['order_id'] == 'ORD-001', "Original order_id should be preserved"
    
    print("  ✅ enrich_order_with_user works correctly!")
    print(f"  Enriched order: {result}")


if __name__ == "__main__":
    print("="*60)
    print("TESTING DATA PARSERS")
    print("="*60)
    
    try:
        test_flatten_order()
        test_extract_categories()
        test_parse_order_items()
        test_enrich_order()
        
        print("\n" + "="*60)
        print("🎉 ALL PARSER TESTS PASSED!")
        print("="*60)
    except AssertionError as e:
        print(f"\n❌ TEST FAILED: {e}")
    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        import traceback
        traceback.print_exc()