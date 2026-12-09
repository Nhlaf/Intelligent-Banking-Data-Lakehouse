# Runbook

## First run

1. Generate synthetic data.
2. Run the lakehouse pipeline.
3. Verify the snapshot.
4. Start FastAPI and Streamlit.

## Commands

```bash
.venv/bin/python -m scripts.generate_data --profile small --quality-demo
.venv/bin/python -m scripts.run_pipeline --data-root data
.venv/bin/python -m scripts.verify_lakehouse --data-root data
.venv/bin/python -m pytest -q
```

## Failure handling

Bronze preserves source history and reruns merge by stable record hash. Silver fails publication on its configured quality gate. Publication retains the previous DuckDB database if a snapshot build fails.
