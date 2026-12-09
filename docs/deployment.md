# Deployment

Local Docker Compose provides API and dashboard services bound to `127.0.0.1`.

```bash
docker compose up --build api dashboard
```

The data volume is mounted read-only for consumers. Generate and publish locally before starting consumers. Java 17 is required by Spark and is not required by the API/dashboard containers for serving-only use.
