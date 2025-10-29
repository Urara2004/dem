import sys
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, avro

from confluent_kafka.avro import AvroConsumer, AvroProducer

conf = {
    'bootstrap.servers': 'localhost:19092',
    'schema.registry.url': 'http://localhost:18081',
    'group.id': '4',
    'auto.offset.reset': 'earliest'
}

consumer = AvroConsumer(conf)
running = True

def consume_loop(consumer, topics):
    try:
        consumer.subscribe(topics)

        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is None: continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    sys.stderr.write('%% %s [%d] reached end at offset %d\n' %
                                     (msg.topic(), msg.partition(), msg.offset()))
                elif msg.error():
                    raise KafkaException(msg.error())
            else:
                consumer.commit(asynchronous=False)

    finally:
        consumer.close()

consume_loop(consumer, ["data"])