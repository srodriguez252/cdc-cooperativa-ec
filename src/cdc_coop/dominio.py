"""Reglas del negocio que no dependen de la base: cédulas, montos y amortización."""
from __future__ import annotations

import random
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

CENTAVO = Decimal("0.01")

APELLIDOS = [
    "Zambrano", "Vera", "Mendoza", "Cedeño", "Chávez", "Pérez", "López", "García",
    "Rodríguez", "Sánchez", "Torres", "Morales", "Castillo", "Guamán", "Quishpe",
    "Andrade", "Espinoza", "Salazar", "Toapanta", "Chicaiza", "Caiza", "Yánez",
    "Naranjo", "Jaramillo", "Villacís", "Paredes", "Cevallos", "Tipán", "Ochoa", "Loor",
    "Teran", "Martinez", "Freire", "Martinez", "Purtchert",
]
NOMBRES = [
    "María", "José", "Luis", "Ana", "Carlos", "Rosa", "Juan", "Carmen", "Jorge",
    "Diana", "Diego", "Gabriela", "Andrés", "Verónica", "Fernando", "Patricia",
    "Santiago", "Daniela", "Marco", "Lucía", "Kevin", "Paola", "Wilson", "Blanca",
    "Ricardo", "Agustina", "Kerly",
]


def redondear(valor: Decimal) -> Decimal:
    return valor.quantize(CENTAVO, rounding=ROUND_HALF_UP)


def cedula(consecutivo: int) -> str:
    """Cédula sintética con dígito verificador válido (módulo 10).

    El consecutivo (0 a 143 999 999) define provincia, tercer dígito y secuencia,
    así dos consecutivos distintos nunca producen la misma cédula.
    """
    provincia = consecutivo % 24 + 1
    resto = consecutivo // 24
    base = f"{provincia:02d}{resto % 6}{resto // 6:06d}"
    if len(base) != 9:
        raise ValueError(f"consecutivo fuera de rango: {consecutivo}")
    suma = 0
    for i, digito in enumerate(base):
        n = int(digito) * (2 if i % 2 == 0 else 1)
        suma += n - 9 if n > 9 else n
    return base + str(-suma % 10)


def persona(rng: random.Random) -> tuple[str, str, str]:
    """(apellidos, nombres, teléfono) al azar."""
    return (
        f"{rng.choice(APELLIDOS)} {rng.choice(APELLIDOS)}",
        f"{rng.choice(NOMBRES)} {rng.choice(NOMBRES)}",
        telefono(rng),
    )


def telefono(rng: random.Random) -> str:
    return f"09{rng.randrange(10**8):08d}"


def monto(rng: random.Random, mediana: float) -> Decimal:
    """Monto con distribución log-normal: muchos pequeños y unos pocos grandes."""
    valor = Decimal(str(round(mediana * rng.lognormvariate(0, 0.9), 2)))
    return max(valor, Decimal("1.00"))


def sumar_meses(fecha: date, meses: int) -> date:
    """Suma meses. Usa como máximo el día 28 para que exista en cualquier mes."""
    total = fecha.year * 12 + fecha.month - 1 + meses
    return date(total // 12, total % 12 + 1, min(fecha.day, 28))


def tabla_amortizacion(
    capital: Decimal, tasa_anual: Decimal, plazo: int, desembolso: date
) -> list[tuple[int, date, Decimal, Decimal]]:
    """Sistema francés (cuota fija): (número, vencimiento, capital, interés).

    La última cuota absorbe el redondeo, así la suma de capitales es exactamente
    el monto del crédito.
    """
    tasa = tasa_anual / 1200
    cuota_fija = redondear(capital * tasa / (1 - (1 + tasa) ** -plazo))
    pendiente, filas = capital, []
    for n in range(1, plazo + 1):
        interes = redondear(pendiente * tasa)
        abono = pendiente if n == plazo else cuota_fija - interes
        filas.append((n, sumar_meses(desembolso, n), abono, interes))
        pendiente -= abono
    return filas