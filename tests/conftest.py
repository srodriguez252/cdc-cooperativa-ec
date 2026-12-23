"""Base de prueba aparte (core_test), para no tocar los datos del core"""
from __future__ import annotations

import psycopg
import pytest
from psycopg import conninfo

from cdc_coop import config as cfg
from cdc_coop.cargar import cargar

BASE_PRUEBA = "core_test"


@pytest.fixture
def dsn() -> str:
    """Un core pequeño y recién creado para cada test."""
    try:
        admin = psycopg.connect(cfg.CORE_DSN, autocommit=True, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.fail("No hay conexión con el core. Levántalo con: docker compose up -d --wait")
    with admin:
        admin.execute(f"DROP DATABASE IF EXISTS {BASE_PRUEBA} WITH (FORCE)")
        admin.execute(f"CREATE DATABASE {BASE_PRUEBA}")
    prueba = conninfo.make_conninfo(cfg.CORE_DSN, dbname=BASE_PRUEBA)
    cargar(prueba, n_socios=200, n_movimientos=2_000)
    return prueba