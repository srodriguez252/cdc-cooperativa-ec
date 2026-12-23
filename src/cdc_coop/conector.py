"""Administra la captura de cambios: conector de Debezium, topics y slot de replicación

Uso:
    python -m cdc_coop.conector registrar    # prepara el core y enciende la captura
    python -m cdc_coop.conector estado       # muestra cómo va
    python -m cdc_coop.conector eliminar     # la apaga y borra conector, slot y topics
"""
from __future__ import annotations

import argparse
import json
import time
import urllib.error
import urllib.request

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg import conninfo

from cdc_coop import config as cfg

# Connect corre en este equipo: se ignora cualquier proxy del sistema
_abrir = urllib.request.build_opener(urllib.request.ProxyHandler({})).open


def _connect(metodo: str, ruta: str, cuerpo: dict | None = None) -> dict | list | None:
    """Llama al API de Kafka Connect. Devuelve None si lo que se pide no existe"""
    pedido = urllib.request.Request(
        f"{cfg.CONNECT_URL}/connectors{ruta}",
        method=metodo,
        data=None if cuerpo is None else json.dumps(cuerpo).encode(),
        headers={"Content-Type": "application/json"},
    )
    for _ in range(30):
        try:
            with _abrir(pedido, timeout=30) as respuesta:
                return json.loads(respuesta.read() or "{}")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            if e.code != 409:   # 409: Connect se está reorganizando, se reintenta
                raise SystemExit(f"Kafka Connect respondió {e.code}: {e.read().decode()}")
            time.sleep(1)
        except urllib.error.URLError:
            break
    raise SystemExit("Kafka Connect no responde. Levántalo con: docker compose up -d --build --wait")


def _esperar(condicion, que: str, segundos: float = 60):
    """Repite la consulta hasta que devuelva algo verdadero, y lo devuelve"""
    limite = time.monotonic() + segundos
    while not (resultado := condicion()):
        if time.monotonic() > limite:
            raise SystemExit(f"Se agotó el tiempo esperando {que}")
        time.sleep(0.5)
    return resultado


def topic(nombre: str, tabla: str) -> str:
    return f"{nombre}.core.{tabla}"


def consumidor() -> Consumer:
    return Consumer({
        "bootstrap.servers": cfg.KAFKA, "group.id": "cdc-coop", "enable.auto.commit": False,
    })


def limites(con: Consumer, nombre_topic: str) -> dict[int, tuple[int, int]]:
    """Primer y último offset de cada partición del topic"""
    particiones = con.list_topics(nombre_topic, timeout=10).topics[nombre_topic].partitions
    return {p: con.get_watermark_offsets(TopicPartition(nombre_topic, p), timeout=10)
            for p in particiones}


def eventos_por_tabla(nombre: str = cfg.CONECTOR) -> dict[str, int]:
    con = consumidor()
    try:
        return {t: sum(fin - inicio for inicio, fin in limites(con, topic(nombre, t)).values())
                for t in cfg.TABLAS}
    finally:
        con.close()


def configuracion(nombre: str, base: str) -> dict[str, str]:
    """La configuración del archivo JSON, apuntada a una base y con un nombre propio"""
    conf = json.loads(cfg.RUTA_CONECTOR.read_text(encoding="utf-8"))
    return conf | {"database.dbname": base, "slot.name": nombre, "topic.prefix": nombre}


def _crear_topics(nombre: str, conf: dict[str, str]) -> None:
    """Crea los topics por adelantado, para que existan aunque una tabla esté vacía"""
    nuevos = [
        NewTopic(
            topic(nombre, t),
            num_partitions=int(conf["topic.creation.default.partitions"]),
            replication_factor=int(conf["topic.creation.default.replication.factor"]),
            config={"retention.ms": conf["topic.creation.default.retention.ms"]},
        )
        for t in cfg.TABLAS
    ]
    admin = AdminClient({"bootstrap.servers": cfg.KAFKA})
    for futuro in admin.create_topics(nuevos).values():
        try:
            futuro.result()
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def registrar(nombre: str = cfg.CONECTOR, dsn: str = cfg.CORE_DSN) -> None:
    """Prepara el core, crea los topics y enciende el conector. Se puede repetir"""
    _connect("GET", "")   # si Connect está apagado, se detiene antes de tocar el core
    with psycopg.connect(dsn) as con:
        con.execute(cfg.RUTA_SQL_CDC.read_text(encoding="utf-8"))
    conf = configuracion(nombre, conninfo.conninfo_to_dict(dsn)["dbname"])
    _crear_topics(nombre, conf)
    _connect("PUT", f"/{nombre}/config", conf)

    def tareas():
        return (_connect("GET", f"/{nombre}/status") or {}).get("tasks")

    for tarea in _esperar(tareas, "a que arranque el conector"):
        if tarea["state"] == "FAILED":
            raise SystemExit(f"El conector falló al arrancar:\n{tarea['trace']}")


def _borrar_slot(nombre: str) -> None:
    """Un slot que nadie lee retiene el log del core hasta llenar el disco"""
    with psycopg.connect(cfg.CORE_DSN) as con:
        slot = con.execute(
            "SELECT database FROM pg_replication_slots WHERE slot_name = %s", (nombre,)
        ).fetchone()
    if slot is None:
        return
    # Un slot solo se puede borrar desde la base en la que se creó
    dsn = conninfo.make_conninfo(cfg.CORE_DSN, dbname=slot[0])
    with psycopg.connect(dsn, autocommit=True) as con:
        _esperar(
            lambda: con.execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                "WHERE slot_name = %s AND NOT active", (nombre,)
            ).rowcount,
            "a que se libere el slot",
        )


def eliminar(nombre: str = cfg.CONECTOR) -> None:
    """Apaga la captura y borra el conector con su avance, el slot y los topics"""
    if _connect("GET", f"/{nombre}") is not None:
        _connect("PUT", f"/{nombre}/stop")

        def detenido():
            estado = _connect("GET", f"/{nombre}/status") or {}
            return estado.get("connector", {}).get("state") == "STOPPED" and not estado["tasks"]

        _esperar(detenido, "a que se detenga el conector")
        # Sin borrar el avance, un conector nuevo con el mismo nombre se saltaría la foto inicial
        _connect("DELETE", f"/{nombre}/offsets")
        _connect("DELETE", f"/{nombre}")

    _borrar_slot(nombre)

    admin = AdminClient({"bootstrap.servers": cfg.KAFKA})
    existentes = admin.list_topics(timeout=10).topics
    propios = [t for t in existentes
               if t.startswith(f"{nombre}.") or t == f"__debezium-heartbeat.{nombre}"]
    if propios:
        for futuro in admin.delete_topics(propios).values():
            futuro.result()


def estado(nombre: str = cfg.CONECTOR, dsn: str = cfg.CORE_DSN) -> None:
    info = _connect("GET", f"/{nombre}/status")
    if info is None:
        raise SystemExit("El conector no está registrado. Regístralo con: "
                         "python -m cdc_coop.conector registrar")
    print(f"Conector {nombre}: {info['connector']['state']}")
    for tarea in info["tasks"]:
        print(f"Tarea {tarea['id']}: {tarea['state']}")
        if "trace" in tarea:
            print(tarea["trace"])

    with psycopg.connect(dsn) as con:
        slot = con.execute(
            "SELECT active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) "
            "FROM pg_replication_slots WHERE slot_name = %s", (nombre,)
        ).fetchone()
        filas = {t: con.execute(f"SELECT count(*) FROM core.{t}").fetchone()[0]
                 for t in cfg.TABLAS}
    if slot:
        print(f"Slot {nombre}: {'en uso' if slot[0] else 'sin uso'}, retiene {slot[1]} de log")

    eventos = eventos_por_tabla(nombre)
    print(f"\n{'tabla':<12}{'filas en el core':>18}{'eventos en Kafka':>18}")
    for t in cfg.TABLAS:
        print(f"{t:<12}{filas[t]:>18,}{eventos[t]:>18,}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Administra la captura de cambios")
    ap.add_argument("accion", choices=("registrar", "estado", "eliminar"))
    accion = ap.parse_args().accion
    if accion == "registrar":
        registrar()
        print("Captura encendida. Mira el avance con: python -m cdc_coop.conector estado")
    elif accion == "eliminar":
        eliminar()
        print("Captura apagada: se borraron el conector, su slot y sus topics")
    else:
        estado()


if __name__ == "__main__":
    main()