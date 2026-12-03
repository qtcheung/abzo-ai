"""
Producer Class
"""
import json, os, time
from datetime import datetime, timezone

class MenuKafkaProducer:

    def __init__ (self,bootstrap_servers='127.0.0.1:9092', bucket_name='qt-menu-data-lake'):
        self.storage_mode = os.getenv('STORAGE_MODE','Kafka').lower()
        self.bootstrap_servers = bootstrap_servers
        self.bucket_name = bucket_name

        if self.storage_mode == 's3':
            import boto3
            self.s3_client = boto3.client('s3')
            self.s3_buffer = {}
            self.producer = None
        else:
            from confluent_kafka import Producer
            config = {
                'bootstrap.servers': self.bootstrap_servers, 
                'client.id':'menu-ingestion-producer', 
                'acks': 'all', 
                'enable.idempotence':True,
                'queue.buffering.max.messages':'500',
                'linger.ms':'50'}
            self.producer = Producer(config)
            self.s3_client = None
            self.s3_buffer = {}

    def delivery_report (self, err, msg):
        if err is not None:
            print(f"Error found: {err}")
        else:
            print(f"Delivered to {msg.topic()} [partition {msg.partition()}] at offset {msg.offset()}")

    def publish_event (self, topic: str, key: str, payload: dict):
        if self.storage_mode == 's3':
            self.s3_buffer.setdefault(topic,[]).append(payload)
            return
        
        encoded_key = key.encode('utf-8') if key is not None else None
        encoded_value = json.dumps(payload).encode('utf-8')
        self.producer.produce(
            topic=topic, 
            key=encoded_key, 
            value=encoded_value, 
            on_delivery=self.delivery_report
        )
        self.producer.poll(0)

    def flush(self):
        if self.storage_mode == 's3':
            date_str = datetime.now(timezone.utc).strftime('%Y-%m-%d')
            for topic, records in self.s3_buffer.items():
                if not records:
                    continue
                payload_str = '\n'.join(json.dumps(record) for record in records)
                s3_key = f"bronze/{topic}/{date_str}/batch_{int(time.time() * 1000)}.jsonl"
                self.s3_client.put_object(
                    Bucket=self.bucket_name,
                    Key=s3_key,
                    Body=payload_str.encode('utf-8'),
                )
                print(f"Direct S3 flush: {len(records)} records -> s3://{self.bucket_name}/{s3_key}")
            self.s3_buffer.clear()
            return
        self.producer.flush()

if __name__ == "__main__":
    producer = MenuKafkaProducer()
    for i in range(5000):
        producer.publish_event('raw_restaurants_events',f'rest_{1}', {'source': 'google', 'id': 'rest_001', 'name': 'Bella Italia', 'cuisine': 'Italian', 'latitude': 34.0734, 'longitude': -117.9171}) 
        producer.publish_event('raw_menu_items_events',f'menu_{1}', {'source': 'google', 'id': 'menu_001', 'dish_name': 'Calzone', 'category': 'Pasta', 'price': 13.07}) 
        producer.flush()
