# CDC desde el core transaccional de una cooperativa
 
Una cooperativa de ahorro y crédito quiere analítica casi en tiempo real, pero su core es un
sistema antiguo que no se puede modificar ni cargar con consultas pesadas. Este proyecto
captura cada cambio del core leyendo su log de transacciones (*change data capture*) y lo
lleva a un lakehouse, con una reconciliación que comprueba que nada se pierde ni se duplica.
 
> Proyecto en construcción. Hoy incluye el core y el simulador de carga.
 
**Stack actual:** PostgreSQL 17 · Python · psycopg 3 · Docker Compose · pytest
**Previsto:** Debezium · Kafka · Apache Iceberg
 
## Arquitectura objetivo
 
```mermaid
flowchart LR
    SIM[Simulador de cajas,<br/>ventanilla y app] --> CORE[(Core<br/>PostgreSQL)]
    CORE -- log de transacciones --> DBZ[Debezium]
    DBZ --> K[[Kafka]]
    K --> B[(Bronce<br/>todos los cambios)]
    B --> P[(Plata<br/>estado actual)]
    P --> O[(Oro<br/>indicadores)]
    CORE -. conteos y sumas .-> R{Reconciliación}
    P -. conteos y sumas .-> R
```
 
## Cómo ejecutarlo
 
Requisitos: Docker y Python 3.11 o superior.
 
```
docker compose up -d --wait
python -m venv .venv
.venv\Scripts\activate          # en Linux o macOS: source .venv/bin/activate
pip install -e ".[dev]"
 
python -m cdc_coop.cargar                            # 20 000 socios y 1 millón de movimientos
python -m cdc_coop.simular --tps 50 --duracion 60    # carga continua
python -m cdc_coop.verificar                         # comprueba que el core cuadra
pytest
```
 
## Documentación
 
- [El core legacy y el simulador](docs/01-core-y-simulador.md): modelo de datos, por qué
  consultar las tablas cada cierto tiempo no sirve, y las reglas que el core siempre cumple.
 