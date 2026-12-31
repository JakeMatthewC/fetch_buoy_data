"""Make the repository importable, and runnable without a .env or a database."""
import os
import sys

from dotenv import load_dotenv

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

# a real .env wins; otherwise use the bundled NDBC frequency table
load_dotenv(os.path.join(REPO, ".env"))
os.environ.setdefault("BUOY_DATA_ROOT", os.path.join(REPO, "tests", "fixtures"))
os.environ.setdefault("FETCH_DATA_ROOT", REPO)
# No test may use the database. Without this, one that does passes on a PC that has it
# and fails on GitHub.
os.environ.update(PGDIRSPEC_HOST="127.0.0.1", PGDIRSPEC_PORT="1")
