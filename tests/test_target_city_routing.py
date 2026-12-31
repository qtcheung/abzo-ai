import os
import subprocess
import sys
from unittest.mock import MagicMock, patch

import pytest


def test_fetch_unscraped_restaurants_parameterizes_target_city_and_limit(monkeypatch):
    monkeypatch.setenv("TARGET_CITY", "West Puente Valley, CA")

    mock_cursor = MagicMock()
    mock_cursor.description = [
        ("source_restaurant_id",),
        ("name",),
        ("address",),
        ("cuisine",),
        ("website",),
    ]
    mock_cursor.fetchall.return_value = [
        ("place_1", "Taco Spot", "123 Main St, West Puente Valley, CA", "Mexican", "https://example.com")
    ]

    mock_conn = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    import menu_agent

    with patch.object(menu_agent, "get_db_conn", return_value=mock_conn):
        rows = menu_agent.fetch_unscraped_restaurants(limit=15)

    assert len(rows) == 1
    assert rows[0]["name"] == "Taco Spot"

    executed_sql, params = mock_cursor.execute.call_args[0]
    assert "LIMIT ?" in executed_sql
    assert "{" not in executed_sql
    assert params == ("west puente valley", "west puente valley", "west puente valley", 15)


@pytest.mark.parametrize("module_name", ["menu_agent", "extract_google"])
def test_cli_target_city_flags_populate_env(module_name):
    code = (
        f"import os, {module_name}; "
        f"{module_name}.load_runtime_secrets(); "
        "assert os.environ['TARGET_CITY'] == 'Monterey Park, CA'; "
        "assert os.environ['TARGET_LAT'] == '34.0625'; "
        "assert os.environ['TARGET_LNG'] == '-118.1228'"
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = "src"
    env.pop("TARGET_CITY", None)
    env.pop("TARGET_LAT", None)
    env.pop("TARGET_LNG", None)

    res = subprocess.run(
        [
            sys.executable,
            "-c",
            code,
            "--target-city=Monterey Park, CA",
            "--target-lat=34.0625",
            "--target-lng=-118.1228",
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr