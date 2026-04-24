import logging
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowFailException
from datetime import datetime, timedelta
import pandas as pd

# Configuración de logs en Airflow
logger = logging.getLogger("airflow.task")

def etl_medallion_master(ds, **kwargs):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    start_time = datetime.now()
    
    logger.info(f"Iniciando proceso ETL para la fecha: {ds}")
    
    try:
        # 1. EXTRACCIÓN CON CONTROL DE ERRORES
        path = f'/tmp/telemetry_{ds}.csv'
        try:
            df = pd.read_csv(path)
            logger.info(f"Archivo cargado exitosamente: {path} | Filas: {len(df)}")
        except FileNotFoundError:
            logger.error(f"Archivo no encontrado en la ruta: {path}")
            raise AirflowFailException("Fallo Crítico: Fuente de datos ausente.")

        # 2. FILTROS Y DATA 
        total_rows = len(df)
        
        # Filtro de registros nulos en columnas críticas
        
        clean_df = df.dropna(subset=['event_id', 'event_timestamp'])
        rejected_count = total_rows - len(clean_df)
        error_rate = (rejected_count / total_rows) * 100

        logger.info(f" Calidad de Datos: {rejected_count} filas rechazadas ({error_rate:.2f}%)")

        #Definición de data con error > 5%
        if error_rate > 5:
            logger.critical(f"Tasa de error ({error_rate:.2f}%) supera el umbral permitido (5%).")
            hook.run(f"INSERT INTO audit.pipeline_logs (job_name, status, error_message) VALUES ('telemetry', 'FAILED', 'DQ_THRESHOLD_EXCEEDED')")
            raise AirflowFailException(f"Pipeline abortado por baja calidad de datos.")

        # 3. UPSERT
        logger.info("Iniciando carga en capa Bronze (Staging)...")
        clean_df.to_sql('stg_temp', hook.get_sqlalchemy_engine(), schema='bronze', if_exists='replace', index=False)
        
        logger.info("Ejecutando UPSERT en capa Silver (Postgres Engine)...")
        upsert_sql = """
            INSERT INTO silver.telemetry_main (event_id, device_id, event_timestamp, metric_value)
            SELECT event_id, device_id, event_timestamp, metric_value FROM bronze.stg_temp
            ON CONFLICT (event_id, event_timestamp) 
            DO UPDATE SET metric_value = EXCLUDED.metric_value, load_timestamp = CURRENT_TIMESTAMP;
        """
        hook.run(upsert_sql)
        
        # 4. REGISTRO DE ÉXITO EN AUDITORÍA
        end_time = datetime.now()
        hook.run(f"INSERT INTO audit.pipeline_logs (job_name, start_time, end_time, rows_processed, rows_rejected, status) "
                 f"VALUES ('telemetry_job', '{start_time}', '{end_time}', {len(clean_df)}, {rejected_count}, 'SUCCESS')")
        
        logger.info(f"ETL finalizado con éxito. Procesados: {len(clean_df)} registros.")

    except Exception as e:
        logger.error(f"Error inesperado durante la ejecución: {str(e)}")

        # Registrar fallo en la tabla de auditoría para el dashboard de BI
        hook.run(f"INSERT INTO audit.pipeline_logs (job_name, status, error_message) VALUES ('telemetry', 'FAILED', '{str(e)[:100]}')")
        raise e