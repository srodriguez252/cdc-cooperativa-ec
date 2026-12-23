"""Operaciones del core. Cada una es una transacción: se aplica completa o no se aplica

Todas reciben una conexión en autocommit y devuelven True si hicieron algo, o False
si el negocio las rechazó (saldo insuficiente, socio sin cuotas pendientes, etc.)
"""
from __future__ import annotations

import random
from datetime import date
from decimal import Decimal

import psycopg

from cdc_coop import config as cfg
from cdc_coop import dominio

CANALES = ("VEN", "CAJ", "APP")


def _fila_al_azar(con: psycopg.Connection, rng: random.Random, tabla: str, columna: str) -> int | None:
    """Salta a un número al azar y toma la primera fila desde ahí (usa el índice)."""
    maximo = con.execute(f"SELECT max({columna}) FROM core.{tabla}").fetchone()[0]
    if maximo is None:
        return None
    return con.execute(
        f"SELECT min({columna}) FROM core.{tabla} WHERE {columna} >= %s",
        (rng.randint(1, maximo),),
    ).fetchone()[0]


def _disponible(con: psycopg.Connection, cuenta: int) -> Decimal:
    """Bloquea la cuenta y devuelve saldo menos retenciones."""
    saldo = con.execute(
        "SELECT saldo FROM core.cuenta WHERE num_cuenta = %s FOR UPDATE", (cuenta,)
    ).fetchone()[0]
    retenido = con.execute(
        "SELECT coalesce(sum(valor), 0) FROM core.retencion WHERE num_cuenta = %s", (cuenta,)
    ).fetchone()[0]
    return saldo - retenido


def _mover(con: psycopg.Connection, cuenta: int, tipo: str, valor: Decimal, canal: str) -> None:
    """Actualiza el saldo y escribe el movimiento. Va siempre dentro de una transacción"""
    saldo = con.execute(
        "UPDATE core.cuenta SET saldo = saldo + %s WHERE num_cuenta = %s RETURNING saldo",
        (valor, cuenta),
    ).fetchone()[0]
    con.execute(
        "INSERT INTO core.movimiento (num_cuenta, tipo, valor, saldo_post, canal) "
        "VALUES (%s, %s, %s, %s, %s)",
        (cuenta, tipo, valor, saldo, canal),
    )


def deposito(con: psycopg.Connection, rng: random.Random) -> bool:
    cuenta = _fila_al_azar(con, rng, "cuenta", "num_cuenta")
    with con.transaction():
        _mover(con, cuenta, "DEP", dominio.monto(rng, 60), rng.choice(CANALES))
    return True


def retiro(con: psycopg.Connection, rng: random.Random) -> bool:
    cuenta = _fila_al_azar(con, rng, "cuenta", "num_cuenta")
    valor = dominio.monto(rng, 50)
    with con.transaction():
        if _disponible(con, cuenta) < valor:
            return False
        _mover(con, cuenta, "RET", -valor, rng.choice(CANALES))
    return True


def transferencia(con: psycopg.Connection, rng: random.Random) -> bool:
    origen = _fila_al_azar(con, rng, "cuenta", "num_cuenta")
    destino = _fila_al_azar(con, rng, "cuenta", "num_cuenta")
    if origen == destino:
        return False
    valor = dominio.monto(rng, 80)
    with con.transaction():
        # Siempre se bloquea primero la cuenta menor: dos transferencias cruzadas
        # (A->B y B->A) no pueden quedarse esperando la una a la otra.
        con.execute(
            "SELECT 1 FROM core.cuenta WHERE num_cuenta = ANY(%s) ORDER BY num_cuenta FOR UPDATE",
            ([origen, destino],),
        )
        if _disponible(con, origen) < valor:
            return False
        _mover(con, origen, "TRS", -valor, "APP")
        _mover(con, destino, "TRE", valor, "APP")
    return True


def pago_cuota(con: psycopg.Connection, rng: random.Random) -> bool:
    credito = _fila_al_azar(con, rng, "credito", "num_credito")
    if credito is None:
        return False
    with con.transaction():
        cuenta, estado = con.execute(
            "SELECT num_cuenta, estado FROM core.credito WHERE num_credito = %s FOR UPDATE",
            (credito,),
        ).fetchone()
        if estado == "C":
            return False
        num_cuota, capital, interes = con.execute(
            "SELECT num_cuota, capital, interes FROM core.cuota "
            "WHERE num_credito = %s AND estado = 'P' ORDER BY num_cuota LIMIT 1",
            (credito,),
        ).fetchone()
        if _disponible(con, cuenta) < capital + interes:
            return False
        _mover(con, cuenta, "PAG", -(capital + interes), "SIS")
        con.execute(
            "UPDATE core.cuota SET estado = 'C', fec_pago = localtimestamp "
            "WHERE num_credito = %s AND num_cuota = %s",
            (credito, num_cuota),
        )
        con.execute(
            "UPDATE core.credito SET saldo_capital = saldo_capital - %(c)s, "
            "estado = CASE WHEN saldo_capital = %(c)s THEN 'C' ELSE 'V' END "
            "WHERE num_credito = %(n)s",
            {"c": capital, "n": credito},
        )
    return True


def desembolso(con: psycopg.Connection, rng: random.Random) -> bool:
    cuenta = _fila_al_azar(con, rng, "cuenta", "num_cuenta")
    capital = Decimal(rng.randrange(5, 101) * 100)
    plazo = rng.choice(cfg.PLAZOS)
    tasa = Decimal(cfg.TASA_ANUAL)
    hoy = date.today()
    with con.transaction():
        credito = con.execute(
            "INSERT INTO core.credito (num_cuenta, monto, tasa_anual, plazo_meses, "
            "saldo_capital, fec_desembolso) VALUES (%s, %s, %s, %s, %s, %s) RETURNING num_credito",
            (cuenta, capital, tasa, plazo, capital, hoy),
        ).fetchone()[0]
        with con.cursor() as cur:
            cur.executemany(
                "INSERT INTO core.cuota (num_credito, num_cuota, fec_vence, capital, interes) "
                "VALUES (%s, %s, %s, %s, %s)",
                [(credito, *c) for c in dominio.tabla_amortizacion(capital, tasa, plazo, hoy)],
            )
        _mover(con, cuenta, "DES", capital, "SIS")
    return True


def crear_retencion(con: psycopg.Connection, rng: random.Random) -> bool:
    cuenta = _fila_al_azar(con, rng, "cuenta", "num_cuenta")
    valor = dominio.monto(rng, 40)
    with con.transaction():
        if _disponible(con, cuenta) < valor:
            return False
        con.execute(
            "INSERT INTO core.retencion (num_cuenta, valor, motivo) VALUES (%s, %s, %s)",
            (cuenta, valor, rng.choice(("Cheque por efectivizar", "Orden judicial", "Garantía"))),
        )
    return True


def liberar_retencion(con: psycopg.Connection, rng: random.Random) -> bool:
    """Borrado físico: después de esto, en el core no queda rastro de la retención"""
    retencion = _fila_al_azar(con, rng, "retencion", "num_retencion")
    borradas = con.execute(
        "DELETE FROM core.retencion WHERE num_retencion = %s", (retencion,)
    ).rowcount
    return borradas == 1


def actualizar_telefono(con: psycopg.Connection, rng: random.Random) -> bool:
    socio = _fila_al_azar(con, rng, "socio", "num_socio")
    con.execute(
        "UPDATE core.socio SET telefono = %s WHERE num_socio = %s",
        (dominio.telefono(rng), socio),
    )
    return True


def nuevo_socio(con: psycopg.Connection, rng: random.Random) -> bool:
    apellidos, nombres, telefono = dominio.persona(rng)
    agencia = rng.choice(cfg.AGENCIAS)[0]
    with con.transaction():
        # La cédula se deriva del número de socio, así nunca se repite.
        socio = con.execute(
            "SELECT nextval(pg_get_serial_sequence('core.socio', 'num_socio'))"
        ).fetchone()[0]
        con.execute(
            "INSERT INTO core.socio (num_socio, cedula, apellidos, nombres, telefono, "
            "cod_agencia, fec_ingreso) VALUES (%s, %s, %s, %s, %s, %s, current_date)",
            (socio, dominio.cedula(socio), apellidos, nombres, telefono, agencia),
        )
        cuenta = con.execute(
            "INSERT INTO core.cuenta (num_socio, tipo, fec_apertura) "
            "VALUES (%s, 'AV', current_date) RETURNING num_cuenta",
            (socio,),
        ).fetchone()[0]
        _mover(con, cuenta, "DEP", dominio.monto(rng, 100), "VEN")
    return True


OPERACIONES = {
    f.__name__: f
    for f in (
        deposito, retiro, transferencia, pago_cuota, actualizar_telefono,
        crear_retencion, liberar_retencion, nuevo_socio, desembolso,
    )
}