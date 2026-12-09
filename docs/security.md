# Security

- Synthetic data only
- `.env` ignored and key placeholders documented
- No credentials in Docker images or workflows
- FastAPI binds locally by default
- SQL agent sends no raw customer PII to the provider
- DuckDB serving is read-only
- SQL execution is restricted to approved aggregate tables
