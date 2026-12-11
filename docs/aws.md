# Optional AWS Deployment

AWS provisioning is not performed. No credentials or paid resources are included.

## Optional S3

- Store only versioned Parquet exports or Delta data.
- Block public access and enable encryption.
- Use least-privilege IAM roles for read/write paths.
- Add budget alerts and teardown procedures before resource creation.

## Optional EC2

- Run API and Streamlit on private ports.
- Use an SSH tunnel or private VPN for access.
- Do not expose FastAPI, n8n or dashboards publicly without authentication.
- Stop or terminate instances and delete storage after testing.
