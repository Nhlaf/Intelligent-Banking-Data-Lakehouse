from banking_lakehouse.agent.sql_guard import validate_sql


def test_approved_select_passes() -> None:
    assert validate_sql("SELECT snapshot_date, transaction_count FROM mart_daily_transactions LIMIT 10") == []


def test_malicious_queries_fail_closed() -> None:
    malicious = [
        "DROP TABLE mart_daily_transactions",
        "SELECT * FROM mart_daily_transactions; SELECT * FROM mart_channel_usage",
        "SELECT * FROM read_csv('secret.csv')",
        "ATTACH 'secret.db' AS secret",
        "SELECT * FROM dim_customer",
        "SELECT * FROM read_json('https://example.invalid/data.json')",
        "SELECT * FROM mart_daily_transactions WHERE snapshot_date IN (SELECT snapshot_date FROM dim_customer)",
    ]
    for sql in malicious:
        assert validate_sql(sql), sql
