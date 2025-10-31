import pandas as pd

from confluent_kafka import admin, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic, NewPartitions

conf = {
    'bootstrap.servers': 'localhost:19092',
    'schema.registry.url': 'http://localhost:18081'
}

admin_client = AdminClient(
    conf=conf
)

def create_partitions(topic, count):
    new_partition = NewPartitions(topic=topic, new_total_count=count)
    try:
        admin_client.create_partitions(new_partitions=[new_partition])
    except KafkaException as ke:
        print("Operation failed locally or on broker")
        print(ke)
    except Exception as e:
        print("An error occurred when creating a topic")
        print(e)

def list_topics(topic=None):
    try:
        return admin_client.list_topics(topic=topic)
    except KafkaException as ke:
        print("Operation failed locally or on broker")
        print(ke)

def create_topic(topic, partitions=None):
    new_topic = NewTopic(topic=topic, num_partitions=partitions)
    try:
        admin_client.create_topics(new_topics=[new_topic])
    except KafkaException as ke:
        print("Operation failed locally or on broker")
        print(ke)
    except Exception as e:
        print("An error occurred when creating a topic")
        print(e)

def delete_topic(topic):
    try:
        admin_client.delete_topics(topic=[topic])
    except KafkaException as ke:
        print("Operation failed locally or on broker")
        print(ke)
    except Exception as e:
        print("An error occurred when creating a topic")
        print(e)