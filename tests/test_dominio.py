from datetime import date
from decimal import Decimal

import pytest

from cdc_coop import dominio


def test_cedula_conocida():
    # 171003406 es el ejemplo clásico del módulo 10: su verificador es 5
    consecutivo = (3406 * 6 + 1) * 24 + 16
    assert dominio.cedula(consecutivo) == "1710034065"


def test_cedulas_unicas_y_de_10_digitos():
    cedulas = {dominio.cedula(i) for i in range(50_000)}
    assert len(cedulas) == 50_000
    assert all(len(c) == 10 and c.isdigit() for c in cedulas)


def test_cedula_fuera_de_rango():
    with pytest.raises(ValueError):
        dominio.cedula(24 * 6 * 1_000_000)


@pytest.mark.parametrize("plazo", [12, 18, 24, 36])
def test_amortizacion_cuadra_al_centavo(plazo):
    capital = Decimal("7300.00")
    filas = dominio.tabla_amortizacion(capital, Decimal("15.60"), plazo, date(2026, 1, 31))
    assert len(filas) == plazo
    assert sum(f[2] for f in filas) == capital
    cuotas = [f[2] + f[3] for f in filas]
    assert len(set(cuotas[:-1])) == 1                       # cuota fija
    assert abs(cuotas[-1] - cuotas[0]) < Decimal("0.50")    # la última absorbe el redondeo


def test_sumar_meses_cruza_el_anio():
    assert dominio.sumar_meses(date(2026, 11, 30), 3) == date(2027, 2, 28)