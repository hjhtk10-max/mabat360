FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends chromium fonts-noto-core fonts-dejavu-core ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY app.py requirements.txt ./
ENV PYTHONUNBUFFERED=1 HOST=0.0.0.0 PORT=10000 DATA_DIR=/tmp/mabat-data
EXPOSE 10000
CMD ["python", "app.py"]
