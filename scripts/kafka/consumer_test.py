import json
from confluent_kafka import Consumer, KafkaError, KafkaException
topic = "steam.players.raw"

conf = {
    "bootstrap.servers": "localhost:19092",
    "group.id": "ck-consumer-test",
    "auto.offset.reset": "earliest",
}

c = Consumer(conf)
c.subscribe([topic])

try:
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise KafkaException(msg.error())
        val = msg.value()
        try:
            data = json.loads(val.decode("utf-8"))
        except Exception:
            data = val
        print(f"[{msg.topic()} p{msg.partition()} @{msg.offset()}] {data}")
        c.commit(msg)
except KeyboardInterrupt:
    pass
finally:
    c.close()
