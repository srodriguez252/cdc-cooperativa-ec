"""Simulador de carga: varias cajas y canales operando a la vez contra el core.

Uso:
    python -m cdc_coop.simular --tps 50 --duracion 60
    python -m cdc_coop.simular --duracion 0          # hasta Ctrl+C
"""
from __future__ import annotations

import argparse
import random
import threading
import time
from collections import Counter

import psycopg

from cdc_coop import config as cfg
from cdc_coop.operaciones import OPERACIONES


class Resultado:
    """Lo que hizo un hilo: operaciones aplicadas, rechazadas y latencias en ms."""

    def __init__(self) -> None:
        self.aplicadas: Counter[str] = Counter()
        self.rechazadas: Counter[str] = Counter()
        self.latencias: list[float] = []
        self.error: Exception | None = None


def _trabajar(
    dsn: str, tps: float, fin: float | None, semilla: int | None,
    parar: threading.Event, res: Resultado,
) -> None:
    rng = random.Random(semilla)
    nombres, pesos = list(cfg.MEZCLA), list(cfg.MEZCLA.values())
    try:
        with psycopg.connect(dsn, autocommit=True) as con:
            siguiente = time.perf_counter()
            while not parar.is_set() and (fin is None or time.perf_counter() < fin):
                nombre = rng.choices(nombres, pesos)[0]
                inicio = time.perf_counter()
                aplicada = OPERACIONES[nombre](con, rng)
                res.latencias.append((time.perf_counter() - inicio) * 1000)
                (res.aplicadas if aplicada else res.rechazadas)[nombre] += 1
                # Llegadas de Poisson: pausas irregulares, como clientes reales.
                siguiente += rng.expovariate(tps)
                parar.wait(max(0.0, siguiente - time.perf_counter()))
    except Exception as e:   # se informa en el hilo principal y se detienen los demás
        res.error = e
        parar.set()


def simular(
    dsn: str = cfg.CORE_DSN, tps: float = 50, duracion: float = 60,
    hilos: int = 4, semilla: int | None = None,
) -> tuple[Resultado, float]:
    """Corre la simulación y devuelve el resultado total y los segundos que duró."""
    parar = threading.Event()
    inicio = time.perf_counter()
    fin = inicio + duracion if duracion else None
    parciales = [Resultado() for _ in range(hilos)]
    trabajadores = [
        threading.Thread(
            target=_trabajar,
            args=(dsn, tps / hilos, fin, None if semilla is None else semilla + i, parar, r),
        )
        for i, r in enumerate(parciales)
    ]
    for t in trabajadores:
        t.start()
    try:
        while any(t.is_alive() for t in trabajadores):
            time.sleep(0.2)
    except KeyboardInterrupt:
        print("\nDeteniendo: se terminan las operaciones en curso...")
        parar.set()
    for t in trabajadores:
        t.join()

    total = Resultado()
    for r in parciales:
        if r.error:
            raise r.error
        total.aplicadas += r.aplicadas
        total.rechazadas += r.rechazadas
        total.latencias += r.latencias
    return total, time.perf_counter() - inicio


def percentil(valores: list[float], p: float) -> float:
    orden = sorted(valores)
    return orden[min(len(orden) - 1, int(len(orden) * p))]


def main() -> None:
    ap = argparse.ArgumentParser(description="Simulador de transacciones del core")
    ap.add_argument("--tps", type=float, default=50, help="operaciones por segundo (en total)")
    ap.add_argument("--duracion", type=float, default=60, help="segundos; 0 = hasta Ctrl+C")
    ap.add_argument("--hilos", type=int, default=4)
    ap.add_argument("--semilla", type=int, default=None)
    args = ap.parse_args()
    if args.tps <= 0 or args.hilos < 1 or args.duracion < 0:
        ap.error("--tps y --hilos deben ser positivos y --duracion no puede ser negativa")

    print(f"Simulando {args.tps:g} operaciones/s con {args.hilos} hilos...")
    res, segundos = simular(cfg.CORE_DSN, args.tps, args.duracion, args.hilos, args.semilla)

    print(f"\n{'operación':<22}{'aplicadas':>10}{'rechazadas':>12}")
    for nombre in cfg.MEZCLA:
        print(f"{nombre:<22}{res.aplicadas[nombre]:>10,}{res.rechazadas[nombre]:>12,}")
    n = len(res.latencias)
    print(f"\n{n:,} operaciones en {segundos:.1f} s ({n / segundos:.1f}/s)")
    if n:
        print(f"Latencia: p50 {percentil(res.latencias, 0.50):.1f} ms · "
              f"p95 {percentil(res.latencias, 0.95):.1f} ms · "
              f"p99 {percentil(res.latencias, 0.99):.1f} ms")


if __name__ == "__main__":
    main()