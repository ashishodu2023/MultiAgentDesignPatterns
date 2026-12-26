"""Read SQL statements from repository-owned .sql files."""
from functools import lru_cache
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@lru_cache
def load_sql(relative_path: str) -> str:
    return (PROJECT_ROOT / relative_path).read_text(encoding="utf-8")


def quote_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def render_sql(relative_path: str, **identifiers: str) -> str:
    statement = load_sql(relative_path)
    for name, identifier in identifiers.items():
        statement = statement.replace(
            "{" + name + "}", quote_identifier(identifier))
    return statement
