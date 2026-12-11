# Databricks Compatibility Notes

These notebooks are manual-upload artifacts for Databricks Free Edition or a compatible workspace. They do not claim that Databricks was executed until a real workspace is available.

- Upload notebooks in this directory to a workspace.
- Replace local `data/exports` paths with Unity Catalog or mounted storage paths.
- Use a serverless or cluster runtime compatible with Delta Lake and the pinned Spark version.
- Validate catalog, permissions and quota before running.
