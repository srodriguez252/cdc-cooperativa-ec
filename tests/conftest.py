"""Bases de prueba aparte, para no tocar los datos del core"""
from __future__ import annotations

import psycopg
import pytest
from psycopg import conninfo

from cdc_coop import config as cfg
from cdc_coop.cargar import cargar


def core_pequeno(base: str) -> str:
    """Crea desde cero una base con un core de 200 socios y devuelve su conexión"""
    try:
        admin = psycopg.connect(cfg.CORE_DSN, autocommit=True, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.fail("No hay conexión con el core. Levántalo con: docker compose up -d --build --wait")
    with admin:
        admin.execute(f"DROP DATABASE IF EXISTS {base} WITH (FORCE)")
        admin.execute(f"CREATE DATABASE {base}")
    dsn = conninfo.make_conninfo(cfg.CORE_DSN, dbname=base)
    cargar(dsn, n_socios=200, n_movimientos=2_000)
    return dsn


@pytest.fixture
def dsn() -> str:
    """Un core pequeño y recién creado para cada test"""
    return core_pequeno("core_test")