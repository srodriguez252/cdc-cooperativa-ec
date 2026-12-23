"""Pruebas de punta a punta: del core a Kafka, con un conector aparte del real"""
import random
from decimal import Decimal

import psycopg
import pytest
from conftest import core_pequeno
from psycopg import conninfo

from cdc_coop import conector
from cdc_coop import config as cfg
from cdc_coop.cargar import cargar
from cdc_coop.seguir import seguir

NOMBRE = "prueba"


@pytest.fixture(scope="module")
def captura():
    """Un core pequeño con su propia captura, encendida una vez para todos los tests"""
    conector.eliminar(NOMBRE)   # por si una corrida anterior se interrumpió
    dsn = core_pequeno("core_captura_test")
    conector.registrar(NOMBRE, dsn)
    filas = {}
    with psycopg.connect(dsn) as con:
        for t in cfg.TABLAS:
            filas[t] = con.execute(f"SELECT count(*) FROM core.{t}").fetchone()[0]
    conector._esperar(lambda: conector.eventos_por_tabla(NOMBRE) == filas, "la foto inicial")
    yield dsn
    conector.eliminar(NOMBRE)


def _seguir(dsn, operacion):
    return seguir(operacion, NOMBRE, dsn, random.Random(1))[1]


def test_un_pago_de_cuota_es_una_sola_transaccion(captura):
    eventos = _seguir(captura, "pago_cuota")
    assert [(e["source"]["table"], e["op"]) for e in eventos] == [
        ("cuenta", "u"), ("movimiento", "c"), ("cuota", "u"), ("credito", "u"),
    ]


def test_el_dinero_llega_exacto(captura):
    cuenta, movimiento = _seguir(captura, "deposito")
    with psycopg.connect(captura) as con:
        valor, saldo = con.execute(
            "SELECT valor, saldo_post FROM core.movimiento WHERE num_mov = %s",
            (movimiento["clave"]["num_mov"],),
        ).fetchone()
    assert isinstance(movimiento["after"]["valor"], str)   # nunca float
    assert Decimal(movimiento["after"]["valor"]) == valor
    assert Decimal(cuenta["after"]["saldo"]) == saldo


def test_un_borrado_llega_con_la_fila_completa(captura):
    creada = _seguir(captura, "crear_retencion")[0]
    borrada = _seguir(captura, "liberar_retencion")[0]
    assert borrada["op"] == "d" and borrada["after"] is None
    assert borrada["before"] == creada["after"]


def test_lo_que_se_deshace_no_llega_a_kafka(captura):
    antes = conector.eventos_por_tabla(NOMBRE)
    with psycopg.connect(captura) as con:
        con.execute("UPDATE core.socio SET telefono = '0999999999'")
        con.rollback()
    _seguir(captura, "deposito")   # posterior en el log: si llegó, lo anterior ya se procesó
    despues = conector.eventos_por_tabla(NOMBRE)
    assert despues == antes | {"cuenta": antes["cuenta"] + 1, "movimiento": antes["movimiento"] + 1}


def test_registrar_otra_vez_no_repite_la_foto(captura):
    antes = conector.eventos_por_tabla(NOMBRE)
    conector.registrar(NOMBRE, captura)
    _seguir(captura, "deposito")
    assert conector.eventos_por_tabla(NOMBRE)["movimiento"] == antes["movimiento"] + 1


def test_el_usuario_de_captura_solo_puede_leer(captura):
    dsn = conninfo.make_conninfo(captura, user="cdc", password="cdc")
    with psycopg.connect(dsn) as con:
        assert con.execute("SELECT count(*) FROM core.socio").fetchone()[0] >= 200
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            con.execute("UPDATE core.cuenta SET saldo = 0")


def test_la_contrasena_no_se_ve_en_connect(captura):
    conf = conector._connect("GET", f"/{NOMBRE}")["config"]
    assert conf["database.password"] == "${env:CDC_PASSWORD}"


def test_no_se_recarga_el_core_con_la_captura_encendida(captura):
    with pytest.raises(SystemExit, match="captura"):
        cargar(captura, n_socios=10, n_movimientos=0, reiniciar=True)


def test_eliminar_no_deja_slot_ni_topics(captura):
    conector.eliminar(NOMBRE)
    with psycopg.connect(captura) as con:
        slots = con.execute(
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name = %s", (NOMBRE,)
        ).fetchone()[0]
    assert slots == 0
    assert set(conector.eventos_por_tabla(NOMBRE).values()) == {0}