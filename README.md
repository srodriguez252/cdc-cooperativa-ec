# CDC desde el core transaccional de una cooperativa
 
Una cooperativa de ahorro y crédito quiere analítica casi en tiempo real, pero su core es un
sistema antiguo que no se puede modificar ni cargar con consultas pesadas. Este proyecto
captura cada cambio del core leyendo su log de transacciones (*change data capture*) y lo
lleva a un lakehouse, con una reconciliación que comprueba que nada se pierde ni se duplica.
 
> Proyecto en construcción. Hoy incluye el core, el simulador de carga y la captura de cambios
> hasta Kafka.
 
**Stack actual:** PostgreSQL 17 · Debezium 3.7 · Kafka 4.3 · Python · Docker Compose · pytest
**Previsto:** Apache Iceberg
 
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
 
## Un pago de cuota, del core a Kafka
 
```
> python -m cdc_coop.seguir pago_cuota
pago_cuota: transacción 21462, 4 evento(s)
 
cuenta      actualiza  num_cuenta=7246
movimiento  inserta    num_mov=1025007
cuota       actualiza  num_credito=872 num_cuota=8
credito     actualiza  num_credito=872
```
 
La salida real incluye también la fila completa de cada evento.
 
## Cómo ejecutarlo
 
Requisitos: Docker y Python 3.11 o superior.
 
```
docker compose up -d --build --wait
python -m venv .venv
.venv\Scripts\activate          # en Linux o macOS: source .venv/bin/activate
pip install -e ".[dev]"
 
python -m cdc_coop.cargar                            # 20 000 socios y 1 millón de movimientos
python -m cdc_coop.conector registrar                # enciende la captura de cambios
python -m cdc_coop.conector estado                   # filas en el core y eventos en Kafka
python -m cdc_coop.simular --tps 50 --duracion 60    # carga continua
python -m cdc_coop.seguir pago_cuota                 # una operación de punta a punta
python -m cdc_coop.verificar                         # comprueba que el core cuadra
pytest
```
 
## Documentación
 
- [El core legacy y el simulador](docs/01-core-y-simulador.md): modelo de datos, por qué
  consultar las tablas cada cierto tiempo no sirve, y las reglas que el core siempre cumple.
- [Captura de cambios con Debezium y Kafka](docs/02-captura-con-debezium.md): cómo se ve un
  cambio en Kafka, cuánto afecta al core y qué cuidados exige.
 