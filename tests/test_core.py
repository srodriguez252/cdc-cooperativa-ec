import random
import threading
from decimal import Decimal

import psycopg
import pytest

from cdc_coop import operaciones as op
from cdc_coop.cargar import cargar
from cdc_coop.simular import simular
from cdc_coop.verificar import verificar


def _uno(dsn, sql, *args):
    with psycopg.connect(dsn) as con:
        return con.execute(sql, args).fetchone()[0]


def test_carga_inicial_cuadra(dsn):
    assert _uno(dsn, "SELECT count(*) FROM core.socio") == 200
    cuentas = _uno(dsn, "SELECT count(*) FROM core.cuenta")
    assert _uno(dsn, "SELECT count(*) FROM core.movimiento") == cuentas + 2_000
    assert _uno(dsn, "SELECT count(*) FROM core.credito") > 0
    assert not any(verificar(dsn).values())


def test_carga_no_borra_un_core_existente(dsn):
    with pytest.raises(SystemExit):
        cargar(dsn, n_socios=10, n_movimientos=0)
    assert _uno(dsn, "SELECT count(*) FROM core.socio") == 200


def test_carga_es_reproducible(dsn):
    huella = "SELECT md5(string_agg(m::text, '|' ORDER BY num_mov)) FROM core.movimiento m"
    antes = _uno(dsn, huella)
    cargar(dsn, n_socios=200, n_movimientos=2_000, reiniciar=True)
    assert _uno(dsn, huella) == antes


@pytest.mark.parametrize("nombre", list(op.OPERACIONES))
def test_cada_operacion_deja_el_core_cuadrado(dsn, nombre):
    rng = random.Random(1)
    with psycopg.connect(dsn, autocommit=True) as con:
        if nombre == "liberar_retencion":
            while not op.crear_retencion(con, rng):
                pass
        assert any(op.OPERACIONES[nombre](con, rng) for _ in range(20))
    assert not any(verificar(dsn).values())


def test_retencion_reduce_el_disponible_y_se_borra(dsn):
    with psycopg.connect(dsn, autocommit=True) as con:
        saldo = con.execute("SELECT saldo FROM core.cuenta WHERE num_cuenta = 1").fetchone()[0]
        con.execute("INSERT INTO core.retencion (num_cuenta, valor, motivo) VALUES (1, 1, 'prueba')")
        with con.transaction():
            assert op._disponible(con, 1) == saldo - 1
        assert op.liberar_retencion(con, random.Random(1))
        assert con.execute("SELECT count(*) FROM core.retencion").fetchone()[0] == 0


def test_transaccion_fallida_no_deja_rastro(dsn):
    movimientos = _uno(dsn, "SELECT count(*) FROM core.movimiento")
    with psycopg.connect(dsn, autocommit=True) as con:
        with pytest.raises(psycopg.errors.CheckViolation), con.transaction():
            op._mover(con, 1, "DEP", Decimal("10"), "VEN")
            op._mover(con, 1, "RET", Decimal("-99999999"), "VEN")   # deja el saldo negativo
    assert _uno(dsn, "SELECT count(*) FROM core.movimiento") == movimientos
    assert not any(verificar(dsn).values())


def test_transferencias_cruzadas_no_se_bloquean(dsn):
    """Con dos cuentas y ocho hilos, casi toda transferencia compite con otra."""
    with psycopg.connect(dsn, autocommit=True) as con:
        con.execute("TRUNCATE core.agencia CASCADE")
        con.execute("INSERT INTO core.agencia VALUES ('001', 'Matriz Quito', 'Quito')")
        con.execute("ALTER SEQUENCE core.socio_num_socio_seq RESTART")
        con.execute("ALTER SEQUENCE core.cuenta_num_cuenta_seq RESTART")
        for i in (1, 2):
            con.execute("INSERT INTO core.socio (cedula, apellidos, nombres, cod_agencia, fec_ingreso) "
                        "VALUES (%s, 'A', 'B', '001', current_date)", (str(i),))
            con.execute("INSERT INTO core.cuenta (num_socio, tipo, fec_apertura) "
                        "VALUES (%s, 'AV', current_date)", (i,))
            op._mover(con, i, "DEP", Decimal("5000"), "VEN")
    errores = []

    def trabajar(semilla):
        rng = random.Random(semilla)
        try:
            with psycopg.connect(dsn, autocommit=True) as con:
                for _ in range(100):
                    op.transferencia(con, rng)
        except psycopg.Error as e:
            errores.append(e)

    hilos = [threading.Thread(target=trabajar, args=(i,)) for i in range(8)]
    for h in hilos:
        h.start()
    for h in hilos:
        h.join()
    assert errores == []
    assert _uno(dsn, "SELECT sum(saldo) FROM core.cuenta") == Decimal("10000")
    assert not any(verificar(dsn).values())


def test_simulacion_concurrente_cuadra(dsn):
    res, _ = simular(dsn, tps=400, duracion=3, hilos=6, semilla=7)
    assert sum(res.aplicadas.values()) > 100
    assert not any(verificar(dsn).values())


def test_verificar_detecta_un_saldo_alterado(dsn):
    with psycopg.connect(dsn) as con:
        con.execute("UPDATE core.cuenta SET saldo = saldo + 0.01 WHERE num_cuenta = 1")
    assert verificar(dsn)["saldo de cuenta = suma de sus movimientos"] == 1