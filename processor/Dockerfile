FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt /app/processor/requirements.txt
RUN pip install --no-cache-dir -r /app/processor/requirements.txt

COPY . /app/processor

CMD ["python", "-m", "processor.main"]
