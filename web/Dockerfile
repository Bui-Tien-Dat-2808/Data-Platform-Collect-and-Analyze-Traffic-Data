FROM python:3.10-slim

WORKDIR /app

COPY web/requirements-web.txt ./requirements-web.txt
RUN pip install --no-cache-dir -r requirements-web.txt

COPY web/ ./web/
COPY config/ ./config/

EXPOSE 8000

CMD ["uvicorn", "web.server:app", "--host", "0.0.0.0", "--port", "8000"]