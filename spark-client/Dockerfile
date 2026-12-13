# Client Spark : même base que le cluster (Ubuntu 24.04, Java 17, Python 3.12),
# pour que le driver et les workers YARN aient exactement les mêmes versions.
FROM apache/hadoop:3.5.0

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3-pip python3-venv \
 && rm -rf /var/lib/apt/lists/* \
 && python3 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir pyspark==3.5.3

ENV SPARK_HOME=/opt/venv/lib/python3.12/site-packages/pyspark
ENV PATH="/opt/venv/bin:${PATH}"
USER hadoop
