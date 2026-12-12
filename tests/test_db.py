import pytest

from ingest import db

ENV = {
    "POSTGRES_USER": "u",
    "POSTGRES_PASSWORD": "p@ss/word",
    "POSTGRES_DB": "ecommerce",
    "POSTGRES_HOST": "db.local",
    "POSTGRES_PORT": "6543",
}


@pytest.fixture
def full_env(monkeypatch):
    for key, value in ENV.items():
        monkeypatch.setenv(key, value)


def test_build_url_reads_env(full_env):
    url = db.build_url()
    assert url.username == "u"
    assert url.password == "p@ss/word"  # special characters survive
    assert url.host == "db.local"
    assert url.port == 6543
    assert url.database == "ecommerce"


def test_missing_variable_fails_with_hint(full_env, monkeypatch):
    monkeypatch.delenv("POSTGRES_PASSWORD")
    with pytest.raises(RuntimeError, match=r"POSTGRES_PASSWORD.*\.env\.example"):
        db.build_url()


def test_password_never_shown_in_url_string(full_env):
    assert "p@ss/word" not in str(db.build_url())
