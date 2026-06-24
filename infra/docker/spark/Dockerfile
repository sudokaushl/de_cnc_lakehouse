FROM apache/spark:4.1.2

USER root

RUN apt-get update && apt-get install -y \
    python3-pip \
    curl \
    procps \
    && rm -rf /var/lib/apt/lists/*

RUN python3 -m pip install -i https://www.piwheels.org/simple/ --upgrade pip

RUN python3 -m pip install --no-cache-dir \
    --default-timeout=300 \
    --retries 10 \
    -i https://www.piwheels.org/simple/ \
    boto3 \
    tenacity \
    python-dotenv

RUN mkdir -p /opt/spark/.ivy2 \
    && chown -R spark:spark /opt/spark/.ivy2

COPY conf/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
WORKDIR /workspace/cnc

USER spark