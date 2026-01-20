FROM flink:1.18-scala_2.12

USER root

RUN apt-get update && \
    apt-get install -y python3 python3-pip && \
    pip3 install --no-cache-dir pyflink && \
    rm -rf /var/lib/apt/lists/*

USER flink
WORKDIR /opt/flink
