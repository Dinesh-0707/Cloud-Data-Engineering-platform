"""Databricks spark_python_task entry point.

The asset bundle syncs the repo to the workspace; this shim puts ``src/`` on the path and
delegates to the same CLI used locally, so there is a single code path for both runtimes.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from mobility.cli import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
