"""One-shot schema setup for production."""
from . import models  # noqa: F401
from .db import create_all, get_engine

if __name__ == "__main__":
    create_all()
    get_engine().dispose()
    print("schema ready")
