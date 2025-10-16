"""
Tests for stream processors
"""
import sys
sys.path.insert(0, 'src')

from processors import OrderProcessor, ProductProcessor


def test_order_processor():
    """Test OrderProcessor"""
    print("\n🔍 Testing OrderProcessor...")
    
    orders = [
        {
            'order_id': 'ORD-001',
            'user_id': 'USR-001',
            'items': [
                {'product_id': 'PRD-001', 'quantity': 2, 'price': 99.99}
            ],
            'total': 199.98,
            'status': 'completed'
        },
        {
            'order_id': 'ORD-002',
            'user_id': 'USR-002',
            'items': [
                {'product_id': 'PRD-002', 'quantity': 1, 'price': 1500.00}
            ],
            'total': 1500.00,
            'status': 'completed'
        },
        {
            'order_id': 'ORD-003',
            'user_id': 'USR-001',
            'items': [
                {'product_id': 'PRD-003', 'quantity': 1, 'price': 50.00}
            ],
            'total': 50.00,
            'status': 'pending'
        }
    ]
    
    processor = OrderProcessor(orders)
    
    # Test filter_completed
    completed = processor.filter_completed_orders().collect()
    assert len(completed) == 2, f"Should have 2 completed orders, got {len(completed)}"
    
    # Test filter_high_value
    processor = OrderProcessor(orders)
    high_value = processor.filter_high_value(1000).collect()
    assert len(high_value) == 1, f"Should have 1 high value order, got {len(high_value)}"
    
    # Test group_by_user
    processor = OrderProcessor(orders)
    grouped = processor.group_by_user()
    assert 'USR-001' in grouped, "USR-001 should be in grouped"
    assert len(grouped['USR-001']) == 2, "USR-001 should have 2 orders"
    
    print("  ✅ OrderProcessor works correctly!")


def test_product_processor():
    """Test ProductProcessor"""
    print("\n🔍 Testing ProductProcessor...")
    
    products = [
        {
            'product_id': 'PRD-001',
            'name': 'Laptop',
            'category': 'Electronics',
            'price': 4999.99,
            'stock': 10
        },
        {
            'product_id': 'PRD-002',
            'name': 'Phone',
            'category': 'Electronics',
            'price': 2999.00,
            'stock': 0
        },
        {
            'product_id': 'PRD-003',
            'name': 'Shoes',
            'category': 'Fashion',
            'price': 599.99,
            'stock': 50
        }
    ]
    
    processor = ProductProcessor(products)
    
    # Test filter_in_stock
    in_stock = processor.filter_in_stock().collect()
    assert len(in_stock) == 2, f"Should have 2 products in stock, got {len(in_stock)}"
    
    # Test filter_by_category
    processor = ProductProcessor(products)
    electronics = processor.filter_by_category('Electronics').collect()
    assert len(electronics) == 2, f"Should have 2 electronics, got {len(electronics)}"
    
    # Test group_by_category
    processor = ProductProcessor(products)
    grouped = processor.group_by_category()
    assert 'Electronics' in grouped, "Electronics category missing"
    assert len(grouped['Electronics']) == 2, "Should have 2 electronics"
    
    print("  ✅ ProductProcessor works correctly!")


if __name__ == "__main__":
    print("="*60)
    print("TESTING STREAM PROCESSORS")
    print("="*60)
    
    try:
        test_order_processor()
        test_product_processor()
        
        print("\n" + "="*60)
        print("🎉 ALL PROCESSOR TESTS PASSED!")
        print("="*60)
    except AssertionError as e:
        print(f"\n❌ TEST FAILED: {e}")
    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        import traceback
        traceback.print_exc()