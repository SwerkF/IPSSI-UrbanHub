FROM python:3.11-slim

WORKDIR /app
ENV PYTHONPATH=/app

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential librdkafka-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

COPY speed_citybikes/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY speed_citybikes/ /app/speed_citybikes/

CMD ["faust", "-A", "speed_citybikes.app", "worker", "-l", "info"]
