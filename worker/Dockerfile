FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY worker.py .

# para ver los prints en tiempo real en docker logs
ENV PYTHONUNBUFFERED=1

CMD ["python", "worker.py"]