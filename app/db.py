from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from .config import get_settings


class Base(DeclarativeBase):
    pass


_engine = None
_factory: sessionmaker[Session] | None = None


def init_engine(url: str | None = None):
    global _engine, _factory
    url = url or get_settings().database_url
    kwargs = {"connect_args": {"check_same_thread": False, "timeout": 30}} if url.startswith("sqlite") else {"pool_size": 10, "max_overflow": 20, "pool_pre_ping": True}
    _engine = create_engine(url, **kwargs)
    _factory = sessionmaker(_engine, expire_on_commit=False)
    return _engine


def get_engine():
    return _engine or init_engine()


def session_factory() -> sessionmaker[Session]:
    get_engine()
    assert _factory is not None
    return _factory


@contextmanager
def session_scope() -> Iterator[Session]:
    """Transaction scope for workers and background code."""
    with session_factory()() as s:
        try:
            yield s
            s.commit()
        except Exception:
            s.rollback()
            raise


def get_db() -> Iterator[Session]:
    with session_factory()() as s:
        yield s


def create_all() -> None:
    Base.metadata.create_all(get_engine())
