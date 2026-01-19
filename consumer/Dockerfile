FROM bde2020/spark-base:3.1.2-hadoop3.2

USER root
RUN apk update && apk add --no-cache python3 py3-pip

WORKDIR /app

COPY requirements.txt .
RUN pip3 install -r requirements.txt

COPY . /app

COPY submit.sh /submit.sh
RUN chmod +x /submit.sh

ENTRYPOINT ["/submit.sh"]
