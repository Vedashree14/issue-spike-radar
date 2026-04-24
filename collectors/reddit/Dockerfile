FROM python:3.11-slim
WORKDIR /app
COPY collectors/reddit/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY shared/ ./shared/
COPY collectors/reddit/reddit_collector.py .
CMD ["python", "reddit_collector.py"]
