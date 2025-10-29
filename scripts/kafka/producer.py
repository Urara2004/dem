import pandas as pd
import argparse
from datetime import datetime
import random
import time

from confluent_kafka import Producer
from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer

conf = {
    'bootstrap.servers': 'localhost:19092',
    'schema.registry.url': 'http://localhost:18081'
}

def start_producer():
    return 0

def main():
    start_producer()

if __name__ == "__main__":
    main()