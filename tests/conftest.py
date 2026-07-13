import os
import time

import pytest
import requests

WRITE_BASE_URL = os.getenv("WRITE_SERVICE_URL", "http://localhost:8080")
READ_BASE_URL = os.getenv("READ_SERVICE_URL", "http://localhost:8081")


def _service_reachable(url: str, timeout: float = 2.0) -> bool:
    try:
        resp = requests.get(f"{url}/health", timeout=timeout)
        return resp.status_code == 200
    except requests.exceptions.RequestException:
        return False


@pytest.fixture(scope="session")
def write_base_url():
    if not _service_reachable(WRITE_BASE_URL):
        pytest.skip(
            f"write-service not reachable at {WRITE_BASE_URL}; "
            "start the stack with `docker-compose up -d` to run integration tests."
        )
    return WRITE_BASE_URL


@pytest.fixture(scope="session")
def read_base_url():
    if not _service_reachable(READ_BASE_URL):
        pytest.skip(
            f"read-service not reachable at {READ_BASE_URL}; "
            "start the stack with `docker-compose up -d` to run integration tests."
        )
    return READ_BASE_URL


def wait_until(predicate, timeout=15, interval=1):
    """Poll `predicate()` until it returns truthy or timeout elapses."""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    return last
