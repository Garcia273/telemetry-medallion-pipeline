
# PRUEBA TÉCNICA: SENIOR DATA ENGINEER 

## Descripción

Para dar cumplimiento en el desarollo del proyecto planteado se implementa un pipeline de datos robusto para procesar 50 millones
de registros de telemtria mensual utilizando una **Arquitectura Medallon** sobre PostgreSQL y Airflow, de esta manera se garantiza
escalabilidad y trazabilidad

graph TD
    subgraph Sources
        S3[Telemetry Logs - S3/Blob]
        ORA[Master Data - Oracle]
    end

    subgraph Data_Platform_Postgres
        direction TB
        subgraph L1_Bronze_Schema
            STG[stg_telemetry_raw]
            STG_M[stg_metadata_oracle]
        end
        
        subgraph L2_Silver_Schema
            DQ_V{Data Quality Gate}
            CORE[telemetry_main_partitioned]
            MAST[dim_devices_master]
        end

        subgraph L3_Gold_Schema
            VIEW[v_daily_device_performance]
            AGG[agg_monthly_telemetry_metrics]
        end
    end

    S3 --> STG
    ORA --> STG_M
    STG --> DQ_V
    DQ_V -->|Passed| CORE
    DQ_V -->|Failed > 5%| ALERT[Airflow Alert/Failure]
    CORE & MAST --> VIEW
    VIEW --> AGG

## Arquitectura

El flujo sigue una segregación lógica en tres capas:
1. **Bronce:** Ingesta cruda con metadatos de auditoría 
2. **Silver:** Datos normalizados, particionados por mes y procesados con lógica **UPSERT**
3. **Gold:** Vistas agregadas listas para Power BI

## Decisiones Técnicas

Estas decisiones garantizan la estabilidad de un entorno de producción en grandes volumes de datos:

* **Idempotencia:** Uso de `ON CONFLICT` en Postgres para permitir re-ejecuciones sin riesgo de duplicidad de datos.
* **SLA Management:** Cofiguración de alertas proactivas mediante `sla_miss_callback`para garantizar la disponibilidad de datos.
* **Data Quality:** Implementación de un filtro del 5% que detiene el pipeline si la cantidad de los datos comprometiera la integrida del DWH.
* **Pushdown Optimiaion:** Se delega el procesamiento pesado al motor de bases de datos, optimizando el uso de CPU y memoria en los Workers de Airflow

## Gestión de SLA: Definición de alertas si un proceso critica no termina.

Para cumplir los requerimientos del negocio de actualización de la información a las 6:00 A.M, se establecen los siguientes procesos como protocolo si llegase a fallar las ejecuciones:

* **Detección Proactiva:** El sistema detecta automáticamente si el proceso sobrepasa el tiempo límite disparando una alerta inmediata a Slack/ PagerDuty.
* **Protocolo de respuesta:** Esto permite intervenir en la tarea bloquada antes de que el usuario final note la falta de actualización.

## Guia Técnica

* **Eficiencia de I/O:** Instruir en la selección explicita de columnas para el tráfico de red y mejorar el performance del DHW.
* **Arquitectura de Memoria:** Enseñar a evitar la carga de datasets masivos en Python. Brindando soluciones en SQL para transformar los datos necesarios, evitando errores.    

# ESTRUCTURA DEL PROYECTO Y EJECUCIÓN

* `/dags`: Código Python del pipeline.
* `/sql`: Scripts DDL de infraestructura.
* `requirements.txt`: Dependencias.







