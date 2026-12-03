FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY warehouse warehouse
COPY migrations migrations
COPY schemas schemas
COPY tests tests
