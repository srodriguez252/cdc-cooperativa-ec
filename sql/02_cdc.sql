-- Prepara el core para la captura de cambios (lo ejecuta el DBA)
-- Se puede correr varias veces: deja siempre el mismo resultado

-- Usuario propio para Debezium: puede leer el log y las tablas, no puede escribir
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'cdc') THEN
        CREATE ROLE cdc LOGIN REPLICATION PASSWORD 'cdc';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'cdc_core') THEN
        CREATE PUBLICATION cdc_core;
    END IF;
END $$;

GRANT USAGE ON SCHEMA core TO cdc;
GRANT SELECT ON ALL TABLES IN SCHEMA core TO cdc;

-- La publicación define qué tablas salen del core
-- La lista es explícita: una tabla nueva no se publica hasta que alguien lo decida
ALTER PUBLICATION cdc_core SET TABLE
    core.agencia, core.socio, core.cuenta, core.movimiento,
    core.credito, core.cuota, core.retencion;

-- Al borrar una fila, el log guarda solo su clave primaria
-- Con FULL guarda la fila completa, y así se sabe qué retención se liberó
ALTER TABLE core.retencion REPLICA IDENTITY FULL;