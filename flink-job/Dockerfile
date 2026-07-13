FROM flink:1.19-java17

WORKDIR /opt/flink/app

# Install Python 3.11, pip, curl (needed for healthchecks and PyFlink)
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        python3 \
        python3-pip \
        python3-dev \
        wget \
        curl \
        ca-certificates \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && rm -rf /var/lib/apt/lists/*

# Download Flink-Kafka SQL connector JAR (required for Flink Table/SQL Kafka connector)
RUN wget -q -O /opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.19.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.19/flink-sql-connector-kafka-3.1.0-1.19.jar

COPY requirements.txt .

RUN pip3 install --no-cache-dir -r requirements.txt

COPY . .

CMD ["python", "/opt/flink/app/main.py"]