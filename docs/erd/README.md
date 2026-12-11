# ERD and Data Architecture Index

These diagrams describe the implemented synthetic banking lakehouse. Source definitions are in `src/banking_lakehouse/generation`, Bronze ingestion in `src/banking_lakehouse/ingestion`, Silver validation in `src/banking_lakehouse/transformation`, dimensional modelling in `src/banking_lakehouse/modelling`, and publication in `src/banking_lakehouse/storage`.

- [Conceptual ERD](./conceptual_erd.md)
- [Logical ERD](./logical_erd.md)
- [Physical ERD](./physical_erd.md)
- [Banking ERD](./banking_erd.md)
- [Warehouse star schema](./warehouse_star_schema.md)
- [Application database ERD](./application_database_erd.md)
- [Data dictionary](../data_dictionary.md)
- [Data lineage](../data_lineage.md)

## Key design rules

- Delta Lake business and surrogate keys are shown for lineage and join semantics.
- Primary-key and foreign-key constraints are informational unless Spark validation explicitly rejects or filters a record.
- Monetary values are integer cents in ZAR.
- UTC timestamps use Spark `timestamp`.
- `fact_transactions` grain is one transaction ID.
- `fact_loan_snapshot` grain is one loan ID per snapshot date.
