# The payment simulator as a container. Run it with:  docker compose run --rm simulator --limit 300000
FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY send_transactions.py peek.py ./
ENTRYPOINT ["python", "send_transactions.py", "--brokers", "redpanda:9092", "--data-dir", "/data"]
CMD ["--limit", "20000"]
