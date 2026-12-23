"""Configuración central del proyecto."""
from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path

RUTA_BASE = Path(__file__).resolve().parents[2]
RUTA_ESQUEMA = RUTA_BASE / "sql" / "01_esquema_core.sql"

# Conexión al core. Se puede cambiar con la variable de entorno CORE_DSN.
CORE_DSN = os.environ.get("CORE_DSN", "postgresql://core:core@127.0.0.1:5433/core")

# Captura de cambios
RUTA_SQL_CDC = RUTA_BASE / "sql" / "02_cdc.sql"
RUTA_CONECTOR = RUTA_BASE / "connect" / "core-postgres.json"
CONNECT_URL = os.environ.get("CONNECT_URL", "http://127.0.0.1:8083")
KAFKA = os.environ.get("KAFKA", "127.0.0.1:9092")
CONECTOR = "coop"   # nombre del conector y de su slot, y prefijo de los topics
TABLAS = ("agencia", "socio", "cuenta", "movimiento", "credito", "cuota", "retencion")

SEMILLA = 42   # misma semilla = misma carga inicial

# Carga inicial
N_SOCIOS = 20_000
N_MOVIMIENTOS = 1_000_000        # además del saldo inicial de cada cuenta
INICIO_HISTORIA = datetime(2026, 6, 1, 8, 0)
FIN_HISTORIA = datetime(2026, 12, 1, 8, 0)
PROB_SEGUNDA_CUENTA = 0.25       # ahorro programado además del ahorro a la vista
PROB_CREDITO = 0.15
TASA_ANUAL = "15.60"
PLAZOS = (12, 18, 24, 36)

AGENCIAS = [
    ("001", "Matriz Quito", "Quito"),
    ("002", "Quito Sur", "Quito"),
    ("003", "Ambato", "Ambato"),
    ("004", "Latacunga", "Latacunga"),
    ("005", "Riobamba", "Riobamba"),
    ("006", "Guayaquil Centro", "Guayaquil"),
]

# Mezcla de operaciones del simulador (pesos relativos)
MEZCLA = {
    "deposito": 34,
    "retiro": 28,
    "transferencia": 18,
    "pago_cuota": 8,
    "actualizar_telefono": 4,
    "crear_retencion": 3,
    "liberar_retencion": 3,
    "nuevo_socio": 1,
    "desembolso": 1,
}