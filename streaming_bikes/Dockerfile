FROM python:3.11-slim

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential librdkafka-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

COPY streaming_bikes/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY streaming_bikes/ /app/

CMD ["python", "collect_bikes_data.py"]
