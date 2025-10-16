## Prerequisites

1. **Docker Desktop** - Install from https://www.docker.com/products/docker-desktop
2. **Python 3.8+**
3. **PostgreSQL client** (optional, for manual queries)

## Quick Start

### 1. Run Automated Setup
```bash
python setup_kafka_spark.py

# Start all services
docker-compose up -d

# Check status
docker-compose ps

# View logs
docker-compose logs -f kafka

pip install -r requirements.txt

python src/database/create_tables.py

# Navigate to project root
cd CS61a_Project

# Start simulator (generates orders and sends to Kafka)
python src/simulators/order_simulator.py

# Console output (debugging)
python src/spark/spark_streaming_consumer.py

# Write to PostgreSQL
python src/spark/spark_streaming_consumer.py --db

# Access Kafka UI
# Open browser: http://localhost:8080

# Check PostgreSQL
psql -h localhost -U ecommerce_user -d ecommerce_db
# Password: ecommerce_pass