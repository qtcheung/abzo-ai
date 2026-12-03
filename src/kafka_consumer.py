"""
Consumer Kafka
"""

import json
from confluent_kafka import Consumer, KafkaException, KafkaError
import boto3
import time
from datetime import datetime, timezone

class MenuKafkaConsumer:

    def __init__ (self, bucket_name='qt-menu-data-lake'):
        self.bucket_name = bucket_name
        self.s3_client = boto3.client('s3')
        config = {
            'bootstrap.servers':'127.0.0.1:9092',
            'group.id':'s3-bronze-sink-group', 
            'auto.offset.reset':'earliest',
            'enable.auto.commit':False
        }
        self.consumer = Consumer(config)
        self.consumer.subscribe(['raw_restaurants_events','raw_menu_items_events'])

    def _safe_commit(self):
        try:
            self.consumer.commit(asynchronous=False)
        except KafkaException as e:
            if e.args[0].code() != KafkaError._NO_OFFSET:
                raise

    def flush_to_s3 (self, topic: str, records: list ):
        if not records:
            return
        payload_str = '\n'.join(json.dumps(record) for record in records)
        date_str = datetime.now(timezone.utc).strftime('%Y-%m-%d')
        s3_key = f"bronze/{topic}/{date_str}/batch_{int(time.time() * 1000)}.jsonl"
        self.s3_client.put_object(Bucket=self.bucket_name,Key=s3_key,Body=payload_str.encode('utf-8'))
        #self.consumer.commit(asynchronous=False)
        print (f"Record count: {len(records)} in {s3_key}")

    def consume_and_flush (self, batch_size=1000):
        buffer = {'raw_restaurants_events': [],'raw_menu_items_events': []}
        flush_interval = 5.0
        last_flush = time.time()
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)
                if msg is None:
                    flushed = False
                    for topic, records in buffer.items():
                        if records:
                            self.flush_to_s3(topic,records)
                            buffer[topic] = []
                            flushed = True
                    if flushed:
                        #self.consumer.commit(asynchronous=False)
                        self._safe_commit()
                        last_flush = time.time()
                    continue
                if msg.error():
                    print(f"Error found: {msg.error()}")
                    continue
                record = json.loads(msg.value().decode('utf-8'))
                buffer[msg.topic()].append(record)
                if len(buffer[msg.topic()]) >= batch_size or (time.time() - last_flush) >= flush_interval:
                    self.flush_to_s3(msg.topic(),buffer[msg.topic()])
                    buffer[msg.topic()] = []
                    self._safe_commit()
                    #self.consumer.commit(asynchronous=False)
                    last_flush = time.time()
        except KeyboardInterrupt:
            print("\nStopping consumer, flushing remaining buffered records...")
        finally:
            flushed = False
            for topic, records in buffer.items():
                if records:
                    self.flush_to_s3(topic, records)
                    buffer[topic] = []
                    #self.consumer.commit(asynchronous=False)
                    flushed = True
            if flushed:
                self._safe_commit()
            self.consumer.close()

if __name__ == '__main__':
    consumer = MenuKafkaConsumer()
    consumer.consume_and_flush()
            
