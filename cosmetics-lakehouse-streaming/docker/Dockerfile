FROM bitnami/spark:3.5.1

USER root
WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY . /app

ENV PYTHONPATH=/app
ENV LAKEHOUSE_FORMAT=delta
