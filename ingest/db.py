"""Database connection helper.

Reads connection settings from environment variables (loaded from .env if present),
so no password is ever written in the source code.
"""

import os

from dotenv import load_dotenv
from sqlalchemy import URL, create_engine
from sqlalchemy.engine import Engine

load_dotenv()


def require_env(name: str) -> str:
    """Return an env var, or fail early with a message that says how to fix it."""
    value = os.getenv(name)
    if not value:
        raise RuntimeError(
            f"Environment variable {name} is not set. "
            "Copy .env.example to .env and fill in the values."
        )
    return value


def build_url() -> URL:
    # URL.create escapes special characters in the password (e.g. @ or /) for us
    return URL.create(
        drivername="postgresql+psycopg2",
        username=require_env("POSTGRES_USER"),
        password=require_env("POSTGRES_PASSWORD"),
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        database=require_env("POSTGRES_DB"),
    )


def get_engine() -> Engine:
    # pool_pre_ping: test a pooled connection before using it, so a DB restart
    # does not surface as a confusing error halfway through a load
    return create_engine(build_url(), pool_pre_ping=True)
