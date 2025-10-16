"""
Tests for data models
"""
import sys
sys.path.insert(0, 'src')

from models import Order, User, Product

def test_order():
    """Test Order class"""
    print("\n🔍 Testing Order class...")
    
    order_data = {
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
    
    order = Order(order_data)
    
    # Test methods
    assert order.get_total_items() == 3, "Total items should be 3"
    assert order.get_product_ids() == ['PRD-001', 'PRD-002'], "Product IDs mismatch"
    assert order.is_completed() == True, "Order should be completed"
    assert order.get_order_date().year == 2025, "Order year should be 2025"
    
    print("  ✅ Order class works correctly!")
    print(f"  {order}")

def test_user():
    """Test User class"""
    print("\n🔍 Testing User class...")
    
    user_data = {
        'user_id': 'USR-001',
        'name': 'John Smith',
        'email': 'john@example.com',
        'registration_date': '2024-01-15',
        'location': {'city': 'Warsaw', 'country': 'Poland'}
    }
    
    user = User(user_data)
    
    # Test methods
    assert user.get_full_name() == 'John Smith', "Name mismatch"
    assert user.get_city() == 'Warsaw', "City mismatch"
    assert user.get_registration_year() == 2024, "Registration year mismatch"
    
    location = user.get_location()
    assert location['city'] == 'Warsaw', "Location city mismatch"
    
    print("  ✅ User class works correctly!")
    print(f"  {user}")

def test_product():
    """Test Product class"""
    print("\n🔍 Testing Product class...")
    
    product_data = {
        'product_id': 'PRD-001',
        'name': 'Laptop Dell XPS 13',
        'category': 'Electronics',
        'subcategory': 'Laptops',
        'price': 4999.99,
        'stock': 15
    }
    
    product = Product(product_data)
    
    # Test methods
    assert product.get_full_category() == 'Electronics/Laptops', "Category mismatch"
    assert product.is_in_stock() == True, "Should be in stock"
    assert product.is_expensive(1000) == True, "Should be expensive"
    assert product.is_expensive(5000) == False, "Should not be expensive"
    assert 'PLN' in product.get_price_formatted(), "Price should include PLN"
    
    print("  ✅ Product class works correctly!")
    print(f"  {product}")

if __name__ == "__main__":
    print("="*60)
    print("TESTING DATA MODELS")
    print("="*60)
    
    try:
        test_order()
        test_user()
        test_product()
        
        print("\n" + "="*60)
        print("🎉 ALL MODEL TESTS PASSED!")
        print("="*60)
    except AssertionError as e:
        print(f"\n❌ TEST FAILED: {e}")
    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        import traceback
        traceback.print_exc()