from kafka import KafkaProducer
import json

def test_kafka():
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    test_message = {
        'message_id': 'test-123',
        'table_name': 'test_table',
        'columns': [
            {'name': 'id', 'data_type': 'integer'},
            {'name': 'name', 'data_type': 'string'},
            {'name': 'age', 'data_type': 'integer'}
        ],
        'data': [
            {'id': 1, 'name': 'John', 'age': 25},
            {'id': 2, 'name': 'Jane', 'age': 30}
        ],
        'timestamp': '2024-01-01T00:00:00'
    }
    
    producer.send('etl-data-topic', test_message)
    producer.flush()
    print("✅ Test message sent to Kafka")

if __name__ == "__main__":
    test_kafka()