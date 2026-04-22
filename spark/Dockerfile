FROM apache/spark:3.4.1-python3

USER root

# Cài Python dependencies
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Download Kafka connector JAR (phải khớp Spark 3.4.1 + Scala 2.12)
#RUN curl -o /opt/spark/jars/spark-sql-kafka.jar \
#https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.4.1/spark-sql-kafka-0-10_2.12-3.4.1.jar

# Download các JAR dependency bắt buộc của kafka connector
#RUN curl -o /opt/spark/jars/kafka-clients.jar \
#https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar && \
#curl -o /opt/spark/jars/spark-token-provider-kafka.jar \
#https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.4.1/spark-token-provider-kafka-0-10_2.12-3.4.1.jar && \
#curl -o /opt/spark/jars/commons-pool2.jar \
#https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

#COPY streaming_job.py /opt/spark/work-dir/streaming_job.py

RUN mkdir -p /home/spark/.ivy2/cache /home/spark/.ivy2/jars && \
    chown -R 185:185 /home/spark/.ivy2


COPY streaming_job.py /opt/spark/work-dir/streaming_job.py
COPY submit_job.sh    /opt/spark/work-dir/submit_job.sh
RUN chmod +x          /opt/spark/work-dir/submit_job.sh

USER 185