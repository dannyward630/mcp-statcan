"""Check startup in fresh interpreters because conftest loads the MCP tools."""

import os
import subprocess
import sys


def test_cli_import_does_not_load_mcp(tmp_path):
    output = subprocess.check_output(
        [
            sys.executable,
            "-c",
            "import sys; import src.cli.main; print('mcp' in sys.modules)",
        ],
        env={**os.environ, "STATCAN_DB_FILE": str(tmp_path / "cli.db")},
        text=True,
    )
    assert output.strip() == "False"


def test_database_directory_created_only_on_first_connection(tmp_path):
    db = tmp_path / "new" / "data.db"
    env = {**os.environ, "STATCAN_DB_FILE": str(db)}
    subprocess.run([sys.executable, "-c", "import src.config"], env=env, check=True)
    assert not db.parent.exists()

    subprocess.run(
        [
            sys.executable,
            "-c",
            "from src.db.connection import get_db_connection; get_db_connection().close()",
        ],
        env=env,
        check=True,
    )
    assert db.is_file()
