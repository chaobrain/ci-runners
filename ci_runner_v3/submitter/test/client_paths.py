"""Locate the client programs in a source checkout or a portable controller bundle."""
from pathlib import Path
import sys

CONTROLLER_DIR = Path(__file__).resolve().parents[1]


def client_directory(name: str) -> Path:
    if (CONTROLLER_DIR / f"{name}.py").is_file():
        return CONTROLLER_DIR
    return CONTROLLER_DIR.parent / name


CI_CLIENT_DIR = client_directory("ci_client")
COMPUTE_CLIENT_DIR = client_directory("compute_client")


def add_client_paths() -> None:
    for directory in (CI_CLIENT_DIR, COMPUTE_CLIENT_DIR):
        if str(directory) not in sys.path:
            sys.path.insert(0, str(directory))
