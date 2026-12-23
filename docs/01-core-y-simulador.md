# 01 · El core legacy y el simulador
 
## El problema
 
El core registra socios, cuentas, movimientos y créditos. El negocio pide indicadores al día,
con dos condiciones: no modificar el core y no afectar su rendimiento en horas de atención.
 
## Modelo de datos
 
```mermaid
erDiagram
    AGENCIA ||--o{ SOCIO : registra
    SOCIO ||--o{ CUENTA : tiene
    CUENTA ||--o{ MOVIMIENTO : acumula
    CUENTA ||--o{ RETENCION : bloquea
    CUENTA ||--o{ CREDITO : cobra
    CREDITO ||--|{ CUOTA : amortiza
```
 
| Tabla | Cómo cambia | Qué obliga a resolver aguas abajo |
|---|---|---|
| `movimiento` | solo `INSERT` | volumen y duplicados |
| `cuenta` | `UPDATE` constante del saldo | quedarse con el último estado, en orden |
| `credito`, `cuota` | `INSERT` y `UPDATE` en la misma transacción | consistencia entre tablas |
| `socio` | `UPDATE` ocasional | historial de cambios |
| `retencion` | `INSERT` y `DELETE` físico | borrados |
 
## Por qué no basta con consultar las tablas cada cierto tiempo
 
Una extracción incremental del tipo `WHERE fecha_modificacion > ultima_corrida` falla aquí por
cuatro razones:
 
1. **No hay fecha de modificación.** Cuando un socio cambia de teléfono, nada en la fila indica
   que cambió. Habría que leer la tabla completa cada vez.
2. **Los borrados no se ven.** Una retención liberada desaparece. Si se creó y se liberó entre
   dos lecturas, la analítica nunca sabrá que existió.
3. **Se pierden los estados intermedios.** Si un saldo cambia cinco veces entre dos lecturas,
   solo se ve el último.
4. **Ni siquiera el número de movimiento es un corte seguro.** La secuencia asigna el número
   antes del `COMMIT`: el movimiento 101 puede confirmarse antes que el 100. Quien lee
   `num_mov > 101` se salta el 100 para siempre.
 
El log de transacciones (WAL) tiene todos los cambios, en orden de confirmación, y PostgreSQL
lo escribe de todas formas para recuperarse de una caída. Leerlo evita consultar las tablas.
 
## Reglas que el core siempre cumple
 
`python -m cdc_coop.verificar` las comprueba, incluso con el simulador corriendo, porque lee
todo sobre una misma foto de la base (`REPEATABLE READ`):
 
- El saldo de cada cuenta es la suma de sus movimientos.
- El saldo posterior de cada movimiento es el anterior más su valor.
- En las transferencias, lo que sale es igual a lo que entra.
- El saldo de capital de cada crédito es la suma de sus cuotas pendientes.
 
Estas mismas reglas sirven después para comprobar el destino: si allá no se cumplen, el
pipeline perdió, duplicó o desordenó algo.
 
## El simulador
 
- Varios hilos, cada uno con su conexión, ejecutan nueve operaciones con pesos distintos
  (`MEZCLA` en `config.py`). Los tiempos entre operaciones son irregulares (Poisson).
- Cada operación es **una transacción**. Un pago de cuota toca cuatro tablas: cuenta,
  movimiento, cuota y crédito.
- Las transferencias bloquean siempre primero la cuenta de número menor. Sin ese orden, dos
  transferencias cruzadas se esperan mutuamente y PostgreSQL cancela una por *deadlock*. Hay
  un test que falla si se quita esa línea.
- Al final informa las latencias p50, p95 y p99. Esa medición, **antes** de activar el CDC, es
  la línea base para medir después cuánto afecta al core.
 
## Decisiones
 
| Decisión | Alternativa | Motivo |
|---|---|---|
| PostgreSQL | SQL Server | En PostgreSQL el CDC lee el log directamente. En SQL Server, un agente copia los cambios a tablas dentro de la misma base, lo que agrega carga al core. Además, la imagen es más liviana. |
| `wal_level` por defecto (`replica`) | `logical` desde el inicio | Así se recibe un core real. Activarlo exige reiniciar la base, y conviene mostrar ese paso. |
| Carga inicial con `COPY` | `INSERT` por filas | Un millón de movimientos en segundos. |
| Semilla fija en la carga | datos distintos cada vez | Cualquiera obtiene los mismos datos iniciales. |
 