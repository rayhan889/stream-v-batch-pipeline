FROM eclipse-temurin:17-jre-jammy AS jre

FROM python:3.11-slim-bookworm
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
RUN pip install --no-cache-dir uv
WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/app/.venv/bin:/opt/java/openjdk/bin:$PATH \
    SPARK_HOME=/app/.venv/lib/python3.11/site-packages/pyspark \
    PYTHONPATH=/app \
    NLTK_DATA=/usr/local/share/nltk_data

RUN python -m nltk.downloader -d $NLTK_DATA stopwords wordnet averaged_perceptron_tagger_eng \
 && chmod -R go-w $NLTK_DATA

ARG MAVEN=https://repo1.maven.org/maven2
ADD $MAVEN/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
    $MAVEN/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
    $MAVEN/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    $MAVEN/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
    $MAVEN/org/mongodb/spark/mongo-spark-connector_2.12/10.4.0/mongo-spark-connector_2.12-10.4.0.jar \
    $MAVEN/org/mongodb/mongodb-driver-sync/5.1.4/mongodb-driver-sync-5.1.4.jar \
    $MAVEN/org/mongodb/mongodb-driver-core/5.1.4/mongodb-driver-core-5.1.4.jar \
    $MAVEN/org/mongodb/bson/5.1.4/bson-5.1.4.jar \
    $MAVEN/org/mongodb/bson-record-codec/5.1.4/bson-record-codec-5.1.4.jar \
    $SPARK_HOME/jars/

COPY . .
