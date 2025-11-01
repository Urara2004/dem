import pandas as pd
from airflow.sdk import dag, task, ObjectStoragePath

url = 's3://dvc-art'
endpointurl = 'http://localhost:9000/'
base = ObjectStoragePath(url)

@dag(
    dag_id="write_to_bucket",
    tags=["dag"]
)

def setup():
    @task
    def write_to_bucket():
        base.mkdir(exist_ok=True)

        # Empty dataframe as placeholder
        df = pd.DataFrame

        path = base / f"test.parquet"
        with path.open("wb") as file:
            df.to_parguet(file)
        return path

    write_to_bucket()

setup()