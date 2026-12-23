"""Postgres access for the web app: one small pool, role app_rw (reads marts/ops, writes only schema `app`)."""

from functools import lru_cache

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from lakehouse.config import settings


@lru_cache
def pool() -> ConnectionPool:
    return ConnectionPool(settings().dsn_for("app_rw"), min_size=1, max_size=8, timeout=5, open=True,
                          check=ConnectionPool.check_connection,  # survives an RDS restart
                          kwargs={"autocommit": True, "row_factory": dict_row,
                                  "options": "-c statement_timeout=10000"})


def rows(sql: str, params: tuple | dict = ()) -> list[dict]:
    with pool().connection() as conn:
        return conn.execute(sql, params).fetchall()


def one(sql: str, params: tuple | dict = ()) -> dict | None:
    with pool().connection() as conn:
        return conn.execute(sql, params).fetchone()


def run(sql: str, params: tuple | dict = ()) -> None:
    with pool().connection() as conn:
        conn.execute(sql, params)
