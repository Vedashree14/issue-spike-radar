FROM python:3.11-slim
WORKDIR /app
COPY llm_summarizer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY llm_summarizer/llm_summarizer.py .
CMD ["python", "llm_summarizer.py"]
