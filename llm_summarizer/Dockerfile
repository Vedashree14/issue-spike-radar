FROM python:3.11-slim
WORKDIR /app
COPY llm_summarizer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY llm_summarizer/llm_summarizer.py .
COPY llm_summarizer/cluster_labeler.py .
CMD ["python", "llm_summarizer.py"]
