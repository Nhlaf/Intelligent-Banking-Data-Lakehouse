FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt requirements.txt
COPY requirements-dev.txt requirements-dev.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY pyproject.toml pyproject.toml
COPY src src
COPY api api
COPY dashboard dashboard
COPY scripts scripts
RUN pip install --no-cache-dir -e .

CMD ["python", "-m", "uvicorn", "api.main:app", "--host", "127.0.0.1", "--port", "8000"]
