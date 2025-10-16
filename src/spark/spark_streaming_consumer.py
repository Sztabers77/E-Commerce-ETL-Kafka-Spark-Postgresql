"""
Spark Streaming Consumer for Real-time Order Processing
Consumes from Kafka, processes orders, writes to PostgreSQL
"""
import os
import sys  
os.environ['HADOOP_HOME'] = r'C:\hadoop'
os.environ['PATH'] = r'C:\hadoop\bin;' + os.environ.get('PATH', '')

# Verify it's set
print(f"✓ HADOOP_HOME: {os.environ['HADOOP_HOME']}")
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum as spark_sum, count, avg, window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, ArrayType, IntegerType, TimestampType
import os
from dotenv import load_dotenv

load_dotenv()

class SparkOrderProcessor:
    """Real-time order processing with Spark Structured Streaming"""
    
    def __init__(self):
        self.spark = SparkSession.builder \
            .appName("KafkaOrderProcessing") \
            .master("local[*]") \
            .config("spark.jars.packages", 
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                    "org.postgresql:postgresql:42.7.0") \
            .config("spark.driver.extraJavaOptions", "-Dhadoop.home.dir=C:/hadoop") \
            .config("spark.executor.extraJavaOptions", "-Dhadoop.home.dir=C:/hadoop") \
            .getOrCreate()
    
        self.spark.sparkContext.setLogLevel("WARN")
        print("✅ Spark Session initialized")
    
    def define_order_schema(self):
        """Define schema for incoming order data"""
        item_schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("unit_price", DoubleType(), True),
            StructField("discount", DoubleType(), True),
            StructField("subtotal", DoubleType(), True)
        ])
        
        return StructType([
            StructField("order_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("user_name", StringType(), True),
            StructField("user_email", StringType(), True),
            StructField("order_date", TimestampType(), True),
            StructField("total_amount", DoubleType(), True),
            StructField("status", StringType(), True),
            StructField("payment_method", StringType(), True),
            StructField("shipping_address", StringType(), True),
            StructField("items", ArrayType(item_schema), True),
            StructField("created_at", TimestampType(), True)
        ])
    
    def read_from_kafka(self):
        """Read streaming data from Kafka"""
        kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:29092')
        kafka_topic = os.getenv('KAFKA_ORDERS_TOPIC', 'orders-raw')
        
        print(f"📡 Connecting to Kafka: {kafka_bootstrap}")
        print(f"📥 Subscribing to topic: {kafka_topic}")
        
        df = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_bootstrap) \
            .option("subscribe", kafka_topic) \
            .option("startingOffsets", "latest") \
            .load()
        
        # Parse JSON from Kafka
        order_schema = self.define_order_schema()
        
        orders_df = df.selectExpr("CAST(value AS STRING) as json_string") \
            .select(from_json(col("json_string"), order_schema).alias("data")) \
            .select("data.*")
        
        print("✅ Kafka stream connected")
        return orders_df
    
    def process_orders(self, orders_df):
        """Process orders - add transformations"""
        from pyspark.sql.functions import explode, col, lit, current_timestamp
        
        # Flatten orders to item level
        items_df = orders_df \
            .withColumn("item", explode("items")) \
            .select(
                col("order_id"),
                col("user_id"),
                col("user_name"),
                col("user_email"),
                col("order_date"),
                col("total_amount").alias("order_total"),
                col("status"),
                col("payment_method"),
                col("item.product_id").alias("product_id"),
                col("item.product_name").alias("product_name"),
                col("item.quantity"),
                col("item.unit_price"),
                col("item.discount"),
                col("item.subtotal"),
                current_timestamp().alias("processed_at")
            )
        
        return items_df
    
    def calculate_aggregations(self, orders_df):
        """Calculate real-time aggregations"""
        from pyspark.sql.functions import window, count, sum as spark_sum, avg
        
        # Aggregate by 1-minute windows
        aggregated = orders_df \
            .withWatermark("order_date", "10 minutes") \
            .groupBy(
                window("order_date", "1 minute"),
                "status"
            ) \
            .agg(
                count("order_id").alias("total_orders"),
                spark_sum("total_amount").alias("total_revenue"),
                avg("total_amount").alias("avg_order_value")
            )
        
        return aggregated
    
    def write_batch_to_postgres(self, batch_df, batch_id, table_name):
        """Write a batch of data to PostgreSQL"""
        if batch_df.count() > 0:
           try:
               # Sprawdź czy istnieje kolumna 'window' i spłaszcz ją
               if 'window' in batch_df.columns:
                   batch_df = batch_df.select(
                       col("window.start").alias("window_start"),
                       col("window.end").alias("window_end"),
                       *[col(c) for c in batch_df.columns if c != 'window']
                   )
               
               # Konfiguracja połączenia do PostgreSQL
               db_url = "jdbc:postgresql://localhost:5432/ecommerce_analytics"
               db_properties = {
                   "user": os.getenv('DB_USER'),
                   "password": os.getenv('DB_PASSWORD'),
                   "driver": "org.postgresql.Driver"
               }
               
               # Zapisz do bazy danych
               batch_df.write.jdbc(
                   url=db_url,
                   table=table_name,
                   mode="append",
                   properties=db_properties
               )
               
               print(f"✅ Batch {batch_id} ({table_name}): Zapisano {batch_df.count()} rekordów do PostgreSQL")
               
           except Exception as e:
               print(f"❌ Błąd zapisu batch {batch_id} do tabeli {table_name}: {e}")
               import traceback
               traceback.print_exc()
        else:
           print(f"ℹ️  Batch {batch_id} ({table_name}): Brak danych do zapisu")
        
    def write_to_console(self, df, output_mode="append"):
           """Write to console for debugging"""
           query = df.writeStream \
               .outputMode(output_mode) \
               .format("console") \
               .option("truncate", "false") \
               .start()
           
           return query
    
    def run(self, write_to_db=False):
        """Run the complete streaming pipeline"""
        print("\n" + "="*60)
        print("🚀 STARTING SPARK STREAMING PIPELINE")
        print("="*60)

        # Step 1: Read from Kafka
        orders_df = self.read_from_kafka()

        # Step 2: Process orders
        processed_df = self.process_orders(orders_df)

        # Step 3: Calculate aggregations
        aggregated_df = self.calculate_aggregations(orders_df)

        # Step 4: Write streams
        if write_to_db:
            print("\n📊 Writing to PostgreSQL...")

            # Query 1: Write processed orders
            query1 = processed_df.writeStream \
                .foreachBatch(lambda batch_df, batch_id: 
                    self.write_batch_to_postgres(batch_df, batch_id, "order_items_stream")
                ) \
                .outputMode("append") \
                .option("checkpointLocation", "C:/tmp/checkpoint/orders") \
                .start()

            # Query 2: Write aggregations
            query2 = aggregated_df.writeStream \
                .foreachBatch(lambda batch_df, batch_id: 
                    self.write_batch_to_postgres(batch_df, batch_id, "order_metrics")
                ) \
                .outputMode("complete") \
                .option("checkpointLocation", "C:/tmp/checkpoint/metrics") \
                .start()
        else:
            print("\n📊 Writing to console (debug mode)...")
            query1 = self.write_to_console(processed_df)
            query2 = self.write_to_console(aggregated_df, "complete")

        print("\n✅ Streaming pipeline started!")
        print("="*60)
        print("📊 Processing orders in real-time...")
        print(f"📊 Query 1 (orders): {query1.name if query1.name else query1.id}")
        print(f"📊 Query 2 (metrics): {query2.name if query2.name else query2.id}")
        print("⏹️  Press Ctrl+C to stop")
        print("="*60)

        # WAŻNE: Czekaj na OBA queries
        try:
            # Uruchom oba queries w tle
            query1.awaitTermination() & query2.awaitTermination()
        except KeyboardInterrupt:
            print("\n\n⏹️  Stopping streams...")
            query1.stop()
            query2.stop()
            self.spark.stop()
            print("✅ Spark streaming stopped")

if __name__ == "__main__":
    import sys
    
    # Check if --db flag is passed
    write_to_db = "--db" in sys.argv
    
    if not write_to_db:
        print("\n⚠️  Running in CONSOLE mode (debugging)")
        print("💡 To write to PostgreSQL, run with: python spark_streaming_consumer.py --db\n")
    
    processor = SparkOrderProcessor()
    processor.run(write_to_db=write_to_db)