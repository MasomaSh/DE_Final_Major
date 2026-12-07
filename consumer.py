import argparse
import json
import os
import psycopg
from confluent_kafka import Consumer
from metrics import calculate_metrics, WINDOW


def store_event(cur, event, msg):
    cur.execute('''INSERT INTO market_trades
        (event_id,event_time,symbol,sector,price,quantity,side,exchange)
        VALUES (%(event_id)s,%(event_time)s,%(symbol)s,%(sector)s,%(price)s,%(quantity)s,%(side)s,%(exchange)s)
        ON CONFLICT (event_id) DO NOTHING''', event)


def analyze_event(cur, event, msg):
    cur.execute('SELECT 1 FROM market_analytics WHERE event_id = %s', (event['event_id'],))
    if cur.fetchone():
        return
    cur.execute('''SELECT price, return_pct FROM market_analytics
        WHERE symbol = %s AND kafka_partition = %s AND kafka_offset < %s
        ORDER BY kafka_offset DESC LIMIT %s''', (event['symbol'], msg.partition(), msg.offset(), WINDOW))
    result = calculate_metrics(event['price'], cur.fetchall())
    row = {**event, **result, 'partition': msg.partition(), 'offset': msg.offset()}
    cur.execute('''INSERT INTO market_analytics
        (event_id,event_time,symbol,price,kafka_partition,kafka_offset,return_pct,rolling_avg_price,
        baseline_return_mean,baseline_return_std,baseline_count,z_score,is_anomaly)
        VALUES (%(event_id)s,%(event_time)s,%(symbol)s,%(price)s,%(partition)s,%(offset)s,%(return_pct)s,
        %(rolling_avg_price)s,%(baseline_return_mean)s,%(baseline_return_std)s,%(baseline_count)s,%(z_score)s,%(is_anomaly)s)
        ON CONFLICT (event_id) DO NOTHING''', row)
    if result['is_anomaly']:
        print(f"ALERT {event['symbol']} z={result['z_score']:.2f}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=['storage', 'analytics'])
    mode = parser.parse_args().mode
    action = store_event if mode == 'storage' else analyze_event
    consumer = Consumer({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
                         'group.id': f'market-{mode}', 'auto.offset.reset': 'earliest',
                         'enable.auto.commit': False, 'enable.auto.offset.store': False})
    try:
        consumer.subscribe([os.getenv('KAFKA_TOPIC', 'market-trades')])
        with psycopg.connect(connect_timeout=10) as conn:
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                event = json.loads(msg.value())
                with conn.transaction():
                    with conn.cursor() as cur:
                        action(cur, event, msg)
                # Commit the Kafka offset only after the SQL transaction succeeds.
                # A crash between commits can replay an event; primary keys make writes idempotent.
                consumer.commit(message=msg, asynchronous=False)
                print(f"{mode}: {event['symbol']} partition={msg.partition()} offset={msg.offset()}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == '__main__':
    main()
