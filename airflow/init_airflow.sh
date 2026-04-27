#!/bin/bash
set -e

airflow db migrate

python3 - <<'PYEOF'
import json
from werkzeug.security import generate_password_hash
import pathlib

pw_file = pathlib.Path("/opt/airflow/simple_auth_manager_passwords.json")
pw_file.write_text(json.dumps({"admin": generate_password_hash("admin")}))
print(f"[INIT] Password set for user 'admin'")
PYEOF
