FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates nmap \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./
RUN pip install --no-cache-dir --requirement requirements.txt

COPY main.py \
    netbox_connection.py \
    netbox_export.py \
    netbox_import.py \
    network_scan.py \
    scan_processor.py \
    logging_utils.py \
    ./

STOPSIGNAL SIGINT

CMD ["python", "main.py"]
