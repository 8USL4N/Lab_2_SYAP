from kafka import KafkaConsumer
import json
import logging
from database import DatabaseManager
import sys

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)

logger = logging.getLogger(__name__)

def main():
    db_manager = DatabaseManager('postgresql://etl_user:etl_password@localhost:5432/etl_db')
    
    consumer = KafkaConsumer(
        'etl-data-topic',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='etl-consumer-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    
    logger.info("🚀 ETL Consumer started successfully!")
    logger.info("📝 Listening for messages in topic 'etl-data-topic'...")
    logger.info("⏳ Waiting for data (Press Ctrl+C to stop)")
    
    try:
        for message in consumer:
            logger.info(f"📨 Received message from partition {message.partition}, offset {message.offset}")
            
            try:
                data = message.value
                logger.info(f"📊 Processing table: {data['table_name']}")
                logger.info(f"📋 Columns: {[col['name'] for col in data['columns']]}")
                logger.info(f"📈 Records: {len(data['data'])}")
                
                if db_manager.create_table(data['table_name'], data['columns']):
                    if db_manager.insert_data(data['table_name'], data['data']):
                        logger.info(f"✅ Successfully processed {len(data['data'])} records into {data['table_name']}")
                    else:
                        logger.error(f"❌ Failed to insert data into {data['table_name']}")
                else:
                    logger.error(f"❌ Failed to create table {data['table_name']}")
                    
            except Exception as e:
                logger.error(f"💥 Error processing message: {str(e)}")
                
    except KeyboardInterrupt:
        logger.info("🛑 Consumer stopped by user")
    except Exception as e:
        logger.error(f"💥 Fatal error: {str(e)}")
    finally:
        consumer.close()
        logger.info("🔚 Consumer stopped")

if __name__ == "__main__":
    main()