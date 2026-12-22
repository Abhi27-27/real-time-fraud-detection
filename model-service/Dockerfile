# The model service as a container. Built and started by docker-compose.yml (service "model-service").
FROM python:3.13-slim
# LightGBM needs the OpenMP runtime, which slim images don't include
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
# the trained model is not baked into the image: docker-compose mounts training/artifacts here
ENV ARTIFACTS_DIR=/artifacts
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
