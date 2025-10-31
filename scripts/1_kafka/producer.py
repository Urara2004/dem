import pandas as pd
import argparse
from datetime import datetime
import random
import time

from confluent_kafka import Producer

conf = {
    'bootstrap.servers': 'localhost:19092',
    'schema.registry.url': 'http://localhost:18081'
}

def start_producer():
    producer = Producer(
        config=conf
    )
    return 0

def main():
    start_producer()

if __name__ == "__main__":
    main()