FROM bde2020/spark-base:3.1.2-hadoop3.2

COPY requirements.txt /app/
RUN cd /app && pip3 install -r requirements.txt

COPY . /app

ENV WINDOW_DURATION "60 seconds"
ENV SLIDE_DURATION "60 seconds"
ENV WINDOW_TYPE "tumbling"

ENV KAFKA_INPUT_TOPIC "crime-events"
ENV KAFKA_OUTPUT_TOPIC "crime-agg"
ENV KAFKA_URL "kafka:9092"

ENV GROUP_BY="primary_type"
ENV EVENT_START="2022-09-16T00:00:00Z"
ENV EVENT_END="2023-09-17T00:00:00Z"
# ENV FILTER_PRIMARY_TYPE="THEFT"

ENV SPARK_MASTER_NAME spark-master
ENV SPARK_MASTER_PORT 7077

ENV SPARK_APPLICATION_PYTHON_LOCATION /app/streaming.py
ENV SPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2"

COPY submit.sh /
CMD ["/bin/bash", "/submit.sh"]
