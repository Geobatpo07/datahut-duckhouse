"""
Pytest configuration and fixtures for DataHut-DuckHouse tests.
"""

import os
import socket
import tempfile
import time
from collections.abc import Generator
from pathlib import Path
from unittest.mock import Mock, patch

import duckdb
import pandas as pd
import pytest


@pytest.fixture(scope="session")
def temp_dir() -> Generator[Path, None, None]:
    """Create a temporary directory for test files."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        yield Path(tmp_dir)


@pytest.fixture
def test_duckdb_path(temp_dir: Path) -> str:
    """Create a temporary DuckDB path for testing."""
    return str(temp_dir / "test.duckdb")


@pytest.fixture
def sample_data() -> pd.DataFrame:
    """Create sample data for testing."""
    return pd.DataFrame(
        {
            "id": [1, 2, 3, 4, 5],
            "name": ["Alice", "Bob", "Charlie", "David", "Eve"],
            "age": [25, 30, 35, 28, 32],
            "city": ["New York", "London", "Paris", "Tokyo", "Sydney"],
        }
    )


@pytest.fixture
def sample_csv_path(temp_dir: Path, sample_data: pd.DataFrame) -> str:
    """Create a sample CSV file for testing."""
    csv_path = temp_dir / "sample.csv"
    sample_data.to_csv(csv_path, index=False)
    return str(csv_path)


@pytest.fixture
def mock_env_vars():
    """Mock environment variables for testing."""
    with patch.dict(
        os.environ,
        {
            "DUCKDB_PATH": "test.duckdb",
            "FLIGHT_SERVER_HOST": "localhost",
            "FLIGHT_SERVER_PORT": "8815",
            "AWS_ACCESS_KEY_ID": "test_key",
            "AWS_SECRET_ACCESS_KEY": "test_secret",
            "S3_ENDPOINT": "http://localhost:9000",
            "ICEBERG_WAREHOUSE": "s3://test-warehouse/",
            "ICEBERG_NAMESPACE": "test",
            "ICEBERG_CATALOG": "test_catalog",
        },
    ):
        yield


@pytest.fixture
def mock_s3_client():
    """Mock S3 client for testing."""
    with patch("boto3.client") as mock_client:
        mock_s3 = Mock()
        mock_client.return_value = mock_s3
        yield mock_s3


@pytest.fixture
def mock_flight_client():
    """Mock Arrow Flight client for testing."""
    with patch("xorq.flight.client.FlightClient") as mock_client:
        yield mock_client


@pytest.fixture
def duckdb_connection(
    test_duckdb_path: str,
) -> Generator[duckdb.DuckDBPyConnection, None, None]:
    """Create a DuckDB connection for testing."""
    conn = duckdb.connect(test_duckdb_path)
    yield conn
    conn.close()


@pytest.fixture(scope="module")
def flight_server(tmp_path_factory):
    """A real in-process Flight server backed by a real ``HybridBackend``, on
    a local temp ``file://`` warehouse -- no Docker, no S3 credentials.
    Shared across ``test_cli.py`` and ``test_ingest_dlt.py`` (step 0, Vague
    1b follow-up: ``dhd ingest``'s ``replace``/``append`` now need a real
    Flight server to write through, same as `dhd create-table`/`dhd insert`)."""
    d = tmp_path_factory.mktemp("dhd_e2e")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]

    old = {
        k: os.environ.get(k)
        for k in (
            "ICEBERG_WAREHOUSE",
            "ICEBERG_WAREHOUSE_PATH",
            "ICEBERG_CATALOG_URI",
            "ICEBERG_CATALOG_TYPE",
            "ICEBERG_CATALOG",
            "ICEBERG_NAMESPACE",
            "ICEBERG_BRANCH",
            "DUCKDB_PATH",
            "FLIGHT_SERVER_HOST",
            "FLIGHT_SERVER_PORT",
        )
    }
    # Empty (not absent): a repo-root .env + load_dotenv() would otherwise
    # repopulate ICEBERG_WAREHOUSE and force this local test onto s3://.
    os.environ["ICEBERG_WAREHOUSE"] = ""
    os.environ["ICEBERG_WAREHOUSE_PATH"] = str(d / "wh")
    os.environ.pop("ICEBERG_CATALOG_URI", None)
    os.environ["ICEBERG_CATALOG_TYPE"] = "sql"
    os.environ["ICEBERG_CATALOG"] = "default"
    os.environ["ICEBERG_NAMESPACE"] = "default"
    os.environ["ICEBERG_BRANCH"] = "main"
    os.environ["DUCKDB_PATH"] = str(d / "duckhouse.duckdb")
    os.environ["FLIGHT_SERVER_HOST"] = "127.0.0.1"
    os.environ["FLIGHT_SERVER_PORT"] = str(port)

    from flight_server.app.xorq_config import get_flight_server

    server = get_flight_server()
    server.serve(block=False)
    time.sleep(1)

    yield port

    try:
        server.close()
    except Exception:  # noqa: BLE001 - best effort teardown
        pass
    for k, v in old.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v
