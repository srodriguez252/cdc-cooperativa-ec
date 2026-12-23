# 02 · Captura de cambios con Debezium y Kafka
 
## Qué hace
 
```mermaid
flowchart LR
    CORE[(Core<br/>PostgreSQL)] -- slot de replicación --> DBZ[Debezium<br/>en Kafka Connect]
    DBZ --> T1[[coop.core.cuenta]]
    DBZ --> T2[[coop.core.movimiento]]
    DBZ --> T3[[un topic por tabla]]
```
 
1. **PostgreSQL** escribe cada cambio en su log de transacciones (WAL). Con `wal_level=logical`,
   el log trae lo necesario para reconstruir cada fila.
2. Una **publicación** define qué tablas salen del core, y un **slot** recuerda hasta qué punto
   del log ya se leyó.
3. **Debezium** toma primero una foto de las tablas y después lee el log. Cada fila insertada,
   actualizada o borrada se convierte en un evento.
4. **Kafka** guarda los eventos, con un topic por tabla. La clave del mensaje es la clave primaria
   de la fila: los cambios de una misma fila van siempre a la misma partición y conservan su orden.
 
## Un pago de cuota, visto desde Kafka
 
`python -m cdc_coop.seguir pago_cuota` ejecuta un pago en el core y muestra lo que llega:
 
```
pago_cuota: transacción 21462, 4 evento(s)
 
cuenta      actualiza  num_cuenta=7246
movimiento  inserta    num_mov=1025007
cuota       actualiza  num_credito=872 num_cuota=8
credito     actualiza  num_credito=872
```
 
Los cuatro comparten el número de transacción (`source.txId`) y cada uno lleva su posición en el
log (`source.lsn`). Con esos dos datos se puede reconstruir el orden y descartar repetidos.
 
| Campo del evento | Contenido |
|---|---|
| `op` | `r` foto inicial, `c` inserción, `u` actualización, `d` borrado |
| `before` | la fila antes del cambio. Solo viene en los borrados de `retencion` |
| `after` | la fila completa después del cambio, vacía en los borrados |
| `source.txId`, `source.lsn` | transacción y posición en el log |
| `source.ts_ms` | hora del commit en el core, en UTC |
 
## Lo que una consulta periódica no vería
 
Las retenciones se borran del core al liberarse. En una corrida de prueba, la tabla `retencion`
quedó con 0 filas, pero Kafka tenía 178 eventos: 89 creadas y 89 liberadas, con su cuenta, valor
y motivo.
 
## Cuánto afecta al core
 
Misma prueba, 50 operaciones por segundo durante 60 segundos, antes y después de encender la
captura:
 
| | p50 | p95 | p99 |
|---|---:|---:|---:|
| Sin captura | 8,7 ms | 15,7 ms | 33,5 ms |
| Con captura | COMPLETAR | COMPLETAR | COMPLETAR |
 
La foto inicial es la excepción: lee las tablas completas una vez. En un core real se programa
fuera del horario de atención.
 
## Decisiones
 
| Decisión | Alternativa | Motivo |
|---|---|---|
| Usuario `cdc`, que solo puede leer | el superusuario del core | Si se filtra su contraseña, no sirve para modificar saldos. |
| Lista explícita de tablas publicadas | todas las del esquema | Una tabla nueva, quizá con datos sensibles, no sale del core sin que alguien lo decida. |
| `REPLICA IDENTITY FULL` solo en `retencion` | en todas las tablas | Hace falta la fila completa al borrar. En las demás tablas solo aumentaría el tamaño del log. |
| Montos como texto | números de JSON | Un número de JSON se suele leer como `float` y pierde exactitud. |
| JSON | Avro con registro de esquemas | Se puede leer a simple vista y evita un servicio más. En producción, Avro ocupa menos y controla los cambios de esquema. |
| Topics sin vencimiento | 7 días, el valor por defecto | Permite reconstruir el lakehouse desde cero en cualquier momento. En producción se limita. |
| Imagen propia de Kafka Connect | imagen de Debezium | Contiene solo el conector que se usa, con versión y checksum fijos. |
| Debezium 3.7.1 con Kafka 4.3.1 | Debezium 3.8.0 | Es la combinación que prueba el equipo de Debezium, y la 3.8.0 acababa de publicarse. |
 
## Cuidados
 
- **Un slot abandonado puede llenar el disco del core.** PostgreSQL guarda el log hasta que el slot
  lo confirma. Si el conector se apaga por mucho tiempo, el log se acumula.
  `python -m cdc_coop.conector estado` muestra cuánto retiene, y `eliminar` borra el slot.
- **Puede haber eventos repetidos.** Debezium garantiza que cada cambio llega al menos una vez:
  tras una caída puede reenviar algunos. Se descartan al cargar, usando la posición en el log.
- **Las fechas del core engañan.** No tienen zona y están en hora de Ecuador, pero Debezium las
  marca con `Z`, como si fueran UTC. Hay que corregirlas al transformar. `source.ts_ms` sí es UTC.
- **No hay orden entre topics.** Kafka ordena dentro de una partición. Entre tablas, el orden se
  recupera con `source.lsn`.
 