FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /srv

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY simulator ./simulator

EXPOSE 8000
# Recovery journal lives here; compose mounts the api-state volume.
ENV STATE_DIR=/var/lib/coldstore
RUN mkdir -p "$STATE_DIR"
# Single worker only: the port pool lives in process memory.
CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
