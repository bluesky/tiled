"""
importing tiled.client should not import any heavy optional dependencies.
"""

import subprocess
import sys

import pytest


@pytest.mark.parametrize("package", ["tiled.client", "tiled.client.aio"])
@pytest.mark.parametrize(
    "module",
    [
        "numpy",
        "pandas",
        "xarray",
    ],
)
def test_no_heavy_imports(package, module):
    code = f"import {package}; import sys; assert '{module}' not in sys.modules"
    subprocess.check_call([sys.executable, "-c", code])
