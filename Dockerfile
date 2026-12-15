FROM python:3.9-slim

WORKDIR /app

# print() output shows up immediately in "docker compose logs"
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
