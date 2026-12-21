import pytest
import stamina


@pytest.fixture
def retries_enabled():
    "Enable stamina retries (disabled in `tests/conftest.py`) without backoff."
    stamina.set_active(True)
    try:
        with stamina.set_testing(True, attempts=3):
            yield
    finally:
        stamina.set_active(False)
