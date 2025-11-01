import pandas as pd
from airflow.sdk import dag, task, ObjectStoragePath

url = 's3://dvc-art'
endpointurl = 'http://localhost:9000/'
base = ObjectStoragePath()

@dag(
    dag_id="read_from_bucket",
    description="",
    tags=["dag"]
)

def setup():
    @task
    def read_from_bucket():
        base.mkdir(exist_ok=True)
        df = pd.DataFrame
        path = base / f"test.parquet"
        with path.open("wb") as file:
            df.to_parguet(file)
        return path

    read_from_bucket()

setup()