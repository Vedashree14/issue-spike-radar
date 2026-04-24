FROM python:3.11-slim

# Install Java (required for Spark)
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless \
    procps \
    && rm -rf /var/lib/apt/lists/*

ENV PYSPARK_PYTHON=python3

WORKDIR /app

# Install Python dependencies
COPY spark/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Download spaCy model
RUN python -m spacy download en_core_web_sm

# Download NLTK stopwords
RUN python -c "import nltk; nltk.download('stopwords', quiet=True)"

# Copy shared utilities and processor
COPY shared/ ./shared/
COPY spark/stream_processor.py .

CMD ["spark-submit", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3", \
     "stream_processor.py"]
