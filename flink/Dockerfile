FROM apache/flink:1.20.1-java17

USER root

# Install Python 3.11 on Ubuntu 22.04 (Jammy) base image
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends \
        software-properties-common \
        ca-certificates \
        curl \
        wget \
        gnupg \
        build-essential && \
    add-apt-repository -y ppa:deadsnakes/ppa && \
    apt-get update -y && \
    apt-get install -y --no-install-recommends \
        python3.11 \
        python3.11-dev \
        python3.11-venv \
        python3.11-distutils && \
    curl -sS https://bootstrap.pypa.io/get-pip.py | python3.11 && \
    update-alternatives --install /usr/bin/python python /usr/bin/python3.11 100 && \
    update-alternatives --install /usr/bin/python3 python3 /usr/bin/python3.11 100 && \
    rm -rf /var/lib/apt/lists/*

# Environment variables for PyFlink
ENV PYTHON_EXECUTABLE=/usr/bin/python3.11 \
    PYFLINK_PYTHON=/usr/bin/python3.11 \
    PYFLINK_CLIENT_EXECUTABLE=/usr/bin/python3.11

# Install PyFlink matching Flink 1.20.1
RUN python3.11 -m pip install --no-cache-dir \
        apache-flink==1.20.1 \
        "kafka-python>=2.0.2" mmh3==5.1.0

# Download Flink SQL Kafka Connector 3.3.0-1.20 (shaded JAR for PyFlink & Flink SQL)
RUN wget -q -O /opt/flink/lib/flink-sql-connector-kafka-3.3.0-1.20.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar

# Prepare persistent directories for Flink jobs and state
RUN mkdir -p /opt/flink/checkpoints /opt/flink/savepoints /opt/flink/usrlib && \
    chown -R flink:flink /opt/flink/checkpoints /opt/flink/savepoints /opt/flink/usrlib /opt/flink/lib/flink-sql-connector-kafka-3.3.0-1.20.jar

ENV PYTHONPATH=/opt/siem
USER flink
WORKDIR /opt/flink
