#!/bin/bash

spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.host=streaming \
  --conf spark.executor.instances=1 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.cores=1 \
  --conf spark.driver.memory=1g \
  ${SPARK_SUBMIT_ARGS} \
  ${SPARK_APPLICATION_PYTHON_LOCATION}
