from confluent_kafka import Producer
import json
import os
from dotenv import load_dotenv
import logging

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class OrderProducer:
    def __init__(self):
        """Initialize Kafka producer for orders"""
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:29092')
        self.topic = os.getenv('KAFKA_ORDERS_TOPIC', 'orders-raw')
        
        conf = {
            'bootstrap.servers': self.bootstrap_servers,
            'client.id': 'order-producer'
        }
        
        self.producer = Producer(conf)
        logger.info(f"✅ Connected to Kafka at {self.bootstrap_servers}")
    
    def delivery_callback(self, err, msg):
        """Callback for message delivery"""
        if err:
            logger.error(f"❌ Failed to deliver message: {err}")
        else:
            logger.info(f"✅ Order sent to {msg.topic()} partition {msg.partition()} offset {msg.offset()}")
    
    def send_order(self, order_data):
        """Send order to Kafka topic"""
        try:
            order_id = order_data.get('order_id')
            
            # Serialize to JSON
            value = json.dumps(order_data).encode('utf-8')
            key = order_id.encode('utf-8') if order_id else None
            
            # Send message
            self.producer.produce(
                self.topic,
                key=key,
                value=value,
                callback=self.delivery_callback
            )
            
            # Wait for delivery
            self.producer.flush()
            
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to send order {order_data.get('order_id')}: {e}")
            return False
    
    def close(self):
        """Close Kafka producer"""
        if self.producer:
            self.producer.flush()
            logger.info("Kafka producer closed")

if __name__ == "__main__":
    # Test producer
    producer = OrderProducer()
    
    test_order = {
        "order_id": "TEST-001",
        "user_id": "U001",
        "order_date": "2025-10-11T10:30:00",
        "total_amount": 99.99,
        "status": "pending",
        "items": [
            {
                "product_id": "P001",
                "quantity": 2,
                "unit_price": 49.99
            }
        ]
    }
    
    producer.send_order(test_order)
    producer.close()