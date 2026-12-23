"""Sigue una operación de punta a punta: la ejecuta en el core y muestra sus eventos en Kafka

Uso:
    python -m cdc_coop.seguir pago_cuota
"""
from __future__ import annotations

import argparse
import json
import random
import time

import psycopg
from confluent_kafka import KafkaException, TopicPartition

from cdc_coop import config as cfg
from cdc_coop import conector
from cdc_coop.operaciones import OPERACIONES

ACCIONES = {"r": "foto", "c": "inserta", "u": "actualiza", "d": "borra"}
ESPERA_MAXIMA = 30.0   # segundos hasta el primer evento
SILENCIO = 1.5         # segundos sin eventos nuevos para dar por completa la transacción


def _ejecutar(dsn: str, operacion: str, rng: random.Random) -> int:
    """Aplica la operación y devuelve el número de su transacción"""
    with psycopg.connect(dsn, autocommit=True) as con:
        for _ in range(200):   # el core puede rechazarla: se prueba con otra cuenta
            with con.transaction():
                aplicada = OPERACIONES[operacion](con, rng)
                transaccion = con.execute(
                    "SELECT pg_current_xact_id()::xid::text::bigint"
                ).fetchone()[0]
            if aplicada:
                return transaccion
    raise SystemExit(f"El core rechazó 200 intentos de {operacion}")


def seguir(
    operacion: str, nombre: str = cfg.CONECTOR, dsn: str = cfg.CORE_DSN,
    rng: random.Random | None = None,
) -> tuple[int, list[dict]]:
    """Devuelve el número de transacción y sus eventos, en el orden del log"""
    con = conector.consumidor()
    try:
        # Se ubica al final de cada topic antes de operar: solo verá lo que pase desde ahora
        con.assign([
            TopicPartition(t, particion, fin)
            for t in (conector.topic(nombre, tabla) for tabla in cfg.TABLAS)
            for particion, (_, fin) in conector.limites(con, t).items()
        ])
        transaccion = _ejecutar(dsn, operacion, rng or random.Random())

        eventos: list[dict] = []
        limite = time.monotonic() + ESPERA_MAXIMA
        while time.monotonic() < limite:
            mensaje = con.poll(0.2)
            if mensaje is None:
                continue
            if mensaje.error():
                raise KafkaException(mensaje.error())
            evento = json.loads(mensaje.value())
            if evento["source"]["txId"] == transaccion:
                evento["clave"] = json.loads(mensaje.key())
                evento["llegada_ms"] = mensaje.timestamp()[1]
                eventos.append(evento)
                limite = time.monotonic() + SILENCIO
    finally:
        con.close()
    return transaccion, sorted(eventos, key=lambda e: e["source"]["lsn"])


def _texto(fila: dict | None) -> str:
    return " ".join(f"{k}={v}" for k, v in fila.items()) if fila else "(vacío)"


def main() -> None:
    ap = argparse.ArgumentParser(description="Sigue una operación desde el core hasta Kafka")
    ap.add_argument("operacion", choices=list(OPERACIONES))
    args = ap.parse_args()

    transaccion, eventos = seguir(args.operacion)
    if not eventos:
        raise SystemExit("No llegó ningún evento. Revisa: python -m cdc_coop.conector estado")
    print(f"{args.operacion}: transacción {transaccion}, {len(eventos)} evento(s)\n")
    for e in eventos:
        print(f"{e['source']['table']:<12}{ACCIONES[e['op']]:<11}{_texto(e['clave'])}")
        print(f"    antes:   {_texto(e['before'])}")
        print(f"    después: {_texto(e['after'])}")
    demora = max(e["llegada_ms"] for e in eventos) - eventos[0]["source"]["ts_ms"]
    print(f"\nDel commit en el core a Kafka: {demora} ms")


if __name__ == "__main__":
    main()