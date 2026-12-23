"""Comprueba que el core cuadra. Termina con código 1 si alguna regla falla

Uso:
    python -m cdc_coop.verificar
"""
from __future__ import annotations

import sys

import psycopg

from cdc_coop import config as cfg

# Cada consulta devuelve cuántas filas rompen la regla: lo correcto es 0
REGLAS = {
    "saldo de cuenta = suma de sus movimientos": """
        SELECT count(*) FROM core.cuenta c
        LEFT JOIN (SELECT num_cuenta, sum(valor) AS total
                   FROM core.movimiento GROUP BY num_cuenta) m USING (num_cuenta)
        WHERE c.saldo <> coalesce(m.total, 0)""",
    "saldo_post = saldo anterior + valor": """
        SELECT count(*) FROM (
            SELECT saldo_post, valor,
                   lag(saldo_post, 1, 0) OVER (PARTITION BY num_cuenta ORDER BY num_mov) AS anterior
            FROM core.movimiento) t
        WHERE saldo_post <> anterior + valor""",
    "transferencias: lo que sale = lo que entra": """
        SELECT count(*) FROM (
            SELECT sum(valor) AS neto FROM core.movimiento WHERE tipo IN ('TRE', 'TRS')) t
        WHERE neto <> 0""",
    "saldo de capital = cuotas pendientes": """
        SELECT count(*) FROM core.credito c
        JOIN (SELECT num_credito, coalesce(sum(capital) FILTER (WHERE estado = 'P'), 0) AS pendiente
              FROM core.cuota GROUP BY num_credito) q USING (num_credito)
        WHERE c.saldo_capital <> q.pendiente OR (c.estado = 'C') <> (q.pendiente = 0)""",
}


def verificar(dsn: str = cfg.CORE_DSN) -> dict[str, int]:
    """Evalúa todas las reglas sobre la misma foto de la base, aunque haya carga."""
    with psycopg.connect(dsn) as con:
        con.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        con.read_only = True
        return {nombre: con.execute(sql).fetchone()[0] for nombre, sql in REGLAS.items()}


def main() -> None:
    resultados = verificar()
    for nombre, fallas in resultados.items():
        print(f"{'OK   ' if fallas == 0 else 'FALLA'}  {nombre}" + (f" ({fallas:,})" if fallas else ""))
    sys.exit(1 if any(resultados.values()) else 0)


if __name__ == "__main__":
    main()