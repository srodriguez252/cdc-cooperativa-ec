"""Carga inicial del core: crea el esquema y lo llena con seis meses de historia

Uso:
    python -m cdc_coop.cargar                 # falla si el core ya existe
    python -m cdc_coop.cargar --reiniciar     # borra el core y lo crea de nuevo
"""
from __future__ import annotations

import argparse
import random
import time
from collections.abc import Iterator
from datetime import date, timedelta
from decimal import Decimal

import psycopg

from cdc_coop import config as cfg
from cdc_coop import dominio

TABLAS_CON_IDENTIDAD = {
    "socio": "num_socio", "cuenta": "num_cuenta",
    "movimiento": "num_mov", "credito": "num_credito",
}


def _copiar(cur: psycopg.Cursor, tabla: str, columnas: str, filas) -> None:
    with cur.copy(f"COPY core.{tabla} ({columnas}) FROM STDIN") as copia:
        for fila in filas:
            copia.write_row(fila)


def _socios(rng: random.Random, n: int) -> Iterator[tuple]:
    codigos = [a[0] for a in cfg.AGENCIAS]
    for num in range(1, n + 1):
        apellidos, nombres, telefono = dominio.persona(rng)
        ingreso = date(2015, 1, 1) + timedelta(days=rng.randrange(3800))
        yield (num, dominio.cedula(num), apellidos, nombres, telefono,
               rng.choice(codigos), "A", ingreso)


def _cuentas(rng: random.Random, n_socios: int) -> list[tuple[int, int, str]]:
    """(num_cuenta, num_socio, tipo). Todo socio tiene una cuenta a la vista."""
    pares = []
    for socio in range(1, n_socios + 1):
        pares.append((socio, "AV"))
        if rng.random() < cfg.PROB_SEGUNDA_CUENTA:
            pares.append((socio, "AP"))
    return [(i, socio, tipo) for i, (socio, tipo) in enumerate(pares, start=1)]


def _movimientos(
    rng: random.Random, saldos: dict[int, Decimal], n: int
) -> Iterator[tuple]:
    """Historia en orden cronológico. Actualiza `saldos` a medida que avanza."""
    num = 0
    for cuenta in saldos:   # saldo con el que cada cuenta entra a la historia
        num += 1
        saldos[cuenta] = dominio.monto(rng, 400)
        yield (num, cuenta, "SIN", saldos[cuenta], saldos[cuenta], "SIS", cfg.INICIO_HISTORIA)

    if n == 0:
        return
    cuentas = list(saldos)
    paso = (cfg.FIN_HISTORIA - cfg.INICIO_HISTORIA) / n
    for i in range(1, n + 1):
        num += 1
        cuenta = rng.choice(cuentas)
        valor = dominio.monto(rng, 60)
        tipo = "DEP"
        if rng.random() < 0.5 and valor <= saldos[cuenta]:
            tipo, valor = "RET", -valor
        saldos[cuenta] += valor
        yield (num, cuenta, tipo, valor, saldos[cuenta],
               rng.choice(("VEN", "CAJ", "APP")), cfg.INICIO_HISTORIA + paso * i)


def _creditos(
    rng: random.Random, cuentas: list[tuple[int, int, str]]
) -> tuple[list[tuple], list[tuple]]:
    """Créditos desembolsados antes de la historia, con sus cuotas vencidas ya cobradas."""
    corte = cfg.INICIO_HISTORIA.date()
    tasa = Decimal(cfg.TASA_ANUAL)
    creditos, cuotas = [], []
    for num_cuenta, _, tipo in cuentas:
        if tipo != "AV" or rng.random() >= cfg.PROB_CREDITO:
            continue
        num = len(creditos) + 1
        capital = Decimal(rng.randrange(5, 101) * 100)
        plazo = rng.choice(cfg.PLAZOS)
        desembolso = corte - timedelta(days=rng.randrange(1, 330))
        saldo = Decimal(0)
        for n, vence, abono, interes in dominio.tabla_amortizacion(
            capital, tasa, plazo, desembolso
        ):
            cobrada = vence < corte
            saldo += 0 if cobrada else abono
            cuotas.append((num, n, vence, abono, interes,
                           "C" if cobrada else "P", vence if cobrada else None))
        creditos.append((num, num_cuenta, capital, tasa, plazo, saldo,
                         "V" if saldo else "C", desembolso))
    return creditos, cuotas


def cargar(
    dsn: str = cfg.CORE_DSN,
    n_socios: int = cfg.N_SOCIOS,
    n_movimientos: int = cfg.N_MOVIMIENTOS,
    reiniciar: bool = False,
) -> dict[str, int]:
    """Crea y llena el core en una sola transacción. Devuelve las filas por tabla."""
    rng = random.Random(cfg.SEMILLA)
    with psycopg.connect(dsn) as con, con.cursor() as cur:
        if reiniciar:
            # Recrear las tablas las saca de la publicación: la captura quedaría muda, sin error
            if cur.execute("SELECT 1 FROM pg_replication_slots "
                           "WHERE database = current_database()").fetchone():
                raise SystemExit("La captura de cambios está encendida. Apágala primero con: "
                                 "python -m cdc_coop.conector eliminar")
            cur.execute("DROP SCHEMA IF EXISTS core CASCADE")
        elif cur.execute("SELECT to_regnamespace('core')").fetchone()[0]:
            raise SystemExit("El core ya existe. Usa --reiniciar para borrarlo y crearlo de nuevo.")
        cur.execute(cfg.RUTA_ESQUEMA.read_text(encoding="utf-8"))

        _copiar(cur, "agencia", "cod_agencia, nombre, canton", cfg.AGENCIAS)
        _copiar(cur, "socio", "num_socio, cedula, apellidos, nombres, telefono, "
                "cod_agencia, estado, fec_ingreso", _socios(rng, n_socios))

        cuentas = _cuentas(rng, n_socios)
        apertura = cfg.INICIO_HISTORIA.date()
        _copiar(cur, "cuenta", "num_cuenta, num_socio, tipo, fec_apertura",
                ((*c, apertura) for c in cuentas))

        saldos = {num: Decimal(0) for num, _, _ in cuentas}
        _copiar(cur, "movimiento", "num_mov, num_cuenta, tipo, valor, saldo_post, canal, fec_mov",
                _movimientos(rng, saldos, n_movimientos))
        # Los saldos finales se conocen al terminar los movimientos: se pasan en bloque.
        cur.execute("CREATE TEMP TABLE tmp_saldo (num_cuenta bigint, saldo numeric) ON COMMIT DROP")
        with cur.copy("COPY tmp_saldo FROM STDIN") as copia:
            for fila in saldos.items():
                copia.write_row(fila)
        cur.execute("UPDATE core.cuenta c SET saldo = t.saldo "
                    "FROM tmp_saldo t WHERE t.num_cuenta = c.num_cuenta")

        creditos, cuotas = _creditos(rng, cuentas)
        _copiar(cur, "credito", "num_credito, num_cuenta, monto, tasa_anual, plazo_meses, "
                "saldo_capital, estado, fec_desembolso", creditos)
        _copiar(cur, "cuota", "num_credito, num_cuota, fec_vence, capital, interes, "
                "estado, fec_pago", cuotas)

        # COPY con números explícitos no mueve las secuencias: se adelantan a mano.
        for tabla, columna in TABLAS_CON_IDENTIDAD.items():
            cur.execute(
                f"SELECT setval(pg_get_serial_sequence('core.{tabla}', '{columna}'), "
                f"max({columna})) FROM core.{tabla} HAVING max({columna}) IS NOT NULL"
            )
        tablas = ("agencia", "socio", "cuenta", "movimiento", "credito", "cuota", "retencion")
        conteos = {
            t: cur.execute(f"SELECT count(*) FROM core.{t}").fetchone()[0] for t in tablas
        }
    with psycopg.connect(dsn, autocommit=True) as con:
        con.execute("ANALYZE")
    return conteos



def main() -> None:
    ap = argparse.ArgumentParser(description="Carga inicial del core")
    ap.add_argument("--socios", type=int, default=cfg.N_SOCIOS)
    ap.add_argument("--movimientos", type=int, default=cfg.N_MOVIMIENTOS)
    ap.add_argument("--reiniciar", action="store_true", help="borra el core y lo crea de nuevo")
    args = ap.parse_args()

    inicio = time.perf_counter()
    conteos = cargar(cfg.CORE_DSN, args.socios, args.movimientos, args.reiniciar)
    for tabla, filas in conteos.items():
        print(f"{tabla:<12}{filas:>12,}")
    print(f"Carga completa en {time.perf_counter() - inicio:.1f} s")


if __name__ == "__main__":
    main()