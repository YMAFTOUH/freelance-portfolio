"""One-shot Metabase bootstrap: create the admin account and register the analytics database.

Safe to run several times: does nothing if Metabase is already set up.
"""

from __future__ import annotations

import os
import sys
import time

import requests

URL = os.environ.get("METABASE_URL", "http://localhost:3000")


def wait_until_healthy(timeout: int = 600) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if requests.get(f"{URL}/api/health", timeout=5).json().get("status") == "ok":
                return
        except requests.RequestException:
            pass
        time.sleep(5)
    sys.exit("Metabase did not become healthy in time")


def main() -> None:
    wait_until_healthy()
    properties = requests.get(f"{URL}/api/session/properties", timeout=30).json()
    token = properties.get("setup-token")
    if properties.get("has-user-setup") or not token:
        print("Metabase already configured, nothing to do.")
        return
    payload = {
        "token": token,
        "user": {
            "first_name": "Data",
            "last_name": "Engineer",
            "email": os.environ.get("METABASE_ADMIN_EMAIL", "admin@example.com"),
            "password": os.environ.get("METABASE_ADMIN_PASSWORD", "Chicago-Taxi-2023"),
            "site_name": "Chicago Taxi Analytics",
        },
        "prefs": {"site_name": "Chicago Taxi Analytics", "allow_tracking": False},
        "database": {
            "engine": "postgres",
            "name": "Chicago Taxi - Gold",
            "details": {
                "host": "postgres",
                "port": 5432,
                "dbname": "analytics",
                "user": "analytics",
                "password": os.environ.get("ANALYTICS_DB_PASSWORD", "analytics"),
                "schema-filters-type": "inclusion",
                "schema-filters-patterns": "gold",
                "ssl": False,
            },
        },
    }
    response = requests.post(f"{URL}/api/setup", json=payload, timeout=60)
    if response.status_code >= 400:
        sys.exit(f"Metabase setup failed: {response.status_code} {response.text[:500]}")
    print("Metabase configured: admin user created, analytics database registered.")


if __name__ == "__main__":
    main()
