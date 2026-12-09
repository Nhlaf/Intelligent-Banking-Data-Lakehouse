from importlib.metadata import version

from banking_lakehouse.config import load_settings
from banking_lakehouse.spark import create_spark_session


def test_locked_versions_and_config() -> None:
    assert version("pyspark") == "3.5.7"
    assert version("delta-spark") == "3.2.1"
    settings = load_settings({"APP_ENV": "test", "DATA_PROFILE": "small"})
    assert settings.app_env == "test"
    assert settings.data_profile == "small"


def test_spark_session_starts() -> None:
    spark = create_spark_session("phase0-test")
    try:
        assert spark.range(3).count() == 3
    finally:
        spark.stop()
