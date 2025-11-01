import pandas as pd
import pathlib
from airflow.sdk import dag, task, ObjectStoragePath

url = 's3://dvc-art'
endpointurl = 'http://localhost:9000/'
base = ObjectStoragePath(url)

@dag(
    dag_id="start_kafka",
    description="Start the Kafka producers for the Cheapshark and Steam API, hourly",
    schedule="@hourly",
    tags=["kafka", "producer", "fetch"]
)
def setup():
    @task
    def start_cheapshark_producer():
        try:
            cheapshark = pathlib.Path("../../1_kafka/cheapshark_producer.py")
            with open(cheapshark) as file:
                exec(file.read())
        except Exception as e:
            print("Cheapshark error:", e)

    start_cheapshark_producer()

    @task
    def start_steam_producer():
        try:
            steam = pathlib.Path("../../1_kafka/steam_producer.py")
            with open(steam) as file:
                exec(file.read())
        except Exception as e:
            print("Steam error:", e)

    start_steam_producer()

setup()