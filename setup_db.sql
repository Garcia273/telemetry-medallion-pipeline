-- Estructura de Schemas
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS audit;

-- Tabla Silver Particionada (50M registros)
CREATE TABLE IF NOT EXISTS silver.telemetry_main (
    event_id VARCHAR(100) NOT NULL,
    device_id INT NOT NULL,
    event_timestamp TIMESTAMP NOT NULL,
    metric_value NUMERIC(18,4),
    load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (event_id, event_timestamp)
) PARTITION BY RANGE (event_timestamp);

-- Ejemplo de Partición (Abril 2026)
CREATE TABLE IF NOT EXISTS silver.telemetry_2026_m04 
PARTITION OF silver.telemetry_main 
FOR VALUES FROM ('2026-04-01') TO ('2026-05-01');