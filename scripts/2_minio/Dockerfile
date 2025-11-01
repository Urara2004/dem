FROM python:3.9 AS init
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY init-minio.py .
CMD ["python", "init-minio.py"]

FROM python:3.9 AS generate
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY generate-and-upload-fake-data.py .
CMD ["python", "generate-and-upload-fake-data.py"]

FROM python:3.9 AS transform
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY data-transform.py .
CMD ["python", "data-transform.py"]