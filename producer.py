import json
import os
import time
from confluent_kafka import Producer
from generator import MarketGenerator


def main():
    topic = os.getenv('KAFKA_TOPIC', 'market-trades')
    interval = float(os.getenv('EVENT_INTERVAL', '1'))
    if interval <= 0:
        raise ValueError('EVENT_INTERVAL must be positive')
    producer = Producer({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
                         'enable.idempotence': True, 'acks': 'all', 'message.timeout.ms': 30000})
    generator = MarketGenerator()
    delivery_errors = []
    def delivered(error, message):
        if error is not None:
            delivery_errors.append(str(error))
        else:
            print(f'SENT {message.key().decode()} partition={message.partition()} offset={message.offset()}')
    try:
        while True:
            event = generator.next_event()
            producer.produce(topic, key=event['symbol'], value=json.dumps(event), on_delivery=delivered)
            # One event/second; wait for broker acknowledgement before moving on.
            if producer.flush(30) or delivery_errors:
                raise RuntimeError(f'Kafka delivery not confirmed: {delivery_errors}')
            time.sleep(interval)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(5)

if __name__ == '__main__':
    main()
