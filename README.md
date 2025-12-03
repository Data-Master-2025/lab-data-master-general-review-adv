![logo_ironhack_blue 7](https://user-images.githubusercontent.com/23629340/40541063-a07a0a8a-601a-11e8-91b5-2f13e4e6b441.png)

# Lab Avanzado | Pipeline Completo de Servicio Postventa SEAT: De Bronze a Gold con Gobernanza

## Objetivo

Implementar un pipeline completo de extremo a extremo (end-to-end) para el servicio postventa de SEAT, desde la ingestión en Bronze hasta la capa Gold analítica, incluyendo data quality, seguridad, observabilidad, automatización y gobernanza completa. Este lab integra todos los conceptos aprendidos en el curso.

## Requisitos

* Conocimientos previos: Todos los conceptos del curso (ETL, modelado, arquitectura Medallion, SQL avanzado, stored procedures, tasks).

## Entrega

- Prepara todos los archivos solicitados en la sección "Entregables"
- Sube tu solución al campus en el campo de entrega correspondiente

## 📊 Escenario SEAT Completo

Eres el arquitecto de datos principal responsable de diseñar e implementar la arquitectura de datos completa para el servicio postventa de SEAT. El sistema debe:

- **Procesar millones de registros** de múltiples fuentes
- **Garantizar calidad de datos** con validaciones automáticas
- **Mantener historial completo** de cambios (SCD Type 2)
- **Optimizar para análisis** con modelo dimensional
- **Automatizar completamente** el pipeline
- **Cumplir con gobernanza** y seguridad de datos
- **Proporcionar observabilidad** completa

## 🧱 Desafío 1 – Arquitectura Bronze Multi-Fuente

### 1.1 Ingestión desde Múltiples Sistemas

Implementa la ingestión de datos desde:

1. **Sistema de Talleres** (archivos CSV diarios)
2. **Sistema de Vehículos** (API REST - simulado)
3. **Sistema de Satisfacción** (streaming - simulado)
4. **Sistema de Recambios** (base de datos legacy)

```sql
-- Bronze: Visitas a talleres
CREATE OR REPLACE TABLE DEV_BRONZE_DB.B_WORKSHOP_SYSTEM.TB_VISITS_RAW (
    RAW_DATA VARIANT,  -- JSON completo
    VISIT_ID STRING,
    VEHICLE_ID STRING,
    WORKSHOP_ID STRING,
    VISIT_DATE STRING,
    SERVICE_TYPE STRING,
    COST STRING,
    PARTS_JSON VARIANT,
    INGESTION_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    SOURCE_SYSTEM VARCHAR(50) DEFAULT 'WORKSHOP_CSV',
    FILE_NAME VARCHAR(500),
    BATCH_ID VARCHAR(100),
    CHECKSUM VARCHAR(64)
)
CLUSTER BY (DATE(INGESTION_TIMESTAMP), SOURCE_SYSTEM)
COMMENT = 'Raw data de visitas a talleres - Bronze layer';

-- Bronze: Vehículos (desde API)
CREATE OR REPLACE TABLE DEV_BRONZE_DB.B_VEHICLE_SYSTEM.TB_VEHICLES_RAW (
    RAW_DATA VARIANT,
    VEHICLE_ID STRING,
    MODEL STRING,
    FUEL_TYPE STRING,
    REGISTRATION_DATE STRING,
    CURRENT_KM STRING,
    CUSTOMER_ID STRING,
    INGESTION_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    SOURCE_SYSTEM VARCHAR(50) DEFAULT 'VEHICLE_API',
    API_ENDPOINT VARCHAR(500),
    BATCH_ID VARCHAR(100)
)
CLUSTER BY (DATE(INGESTION_TIMESTAMP))
COMMENT = 'Raw data de vehículos desde API - Bronze layer';
```

### 1.2 Sistema de Control de Ingestión

```sql
CREATE OR REPLACE TABLE DEV_BRONZE_DB.B_METADATA.TB_INGESTION_LOG (
    INGESTION_ID VARCHAR(100) DEFAULT UUID_STRING(),
    SOURCE_SYSTEM VARCHAR(50) NOT NULL,
    FILE_NAME VARCHAR(500),
    BATCH_ID VARCHAR(100) NOT NULL,
    INGESTION_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    ROWS_INGESTED NUMBER DEFAULT 0,
    FILE_SIZE_BYTES NUMBER,
    CHECKSUM VARCHAR(64),
    STATUS VARCHAR(20) DEFAULT 'SUCCESS',  -- 'SUCCESS', 'FAILED', 'PARTIAL'
    ERROR_MESSAGE VARCHAR(1000),
    EXECUTION_TIME_MS NUMBER
)
CLUSTER BY (INGESTION_TIMESTAMP, SOURCE_SYSTEM)
COMMENT = 'Log de todas las ingestas en Bronze';
```

> ✅ **Entregable**: `01-bronze-multi-source.sql` con estructura Bronze completa.

## 🧼 Desafío 2 – Silver con Data Quality y SCD Type 2

### 2.1 Framework de Data Quality Completo

Implementa un sistema de data quality que incluya:

1. **Reglas configurables**
2. **Validaciones automáticas**
3. **Registro de errores**
4. **Alertas**

```sql
-- Tabla de reglas (ya creada en labs anteriores, pero adaptada a SEAT)
CREATE OR REPLACE TABLE DEV_SILVER_DB.S_METADATA.TB_DATA_QUALITY_RULES (
    RULE_ID VARCHAR(100) PRIMARY KEY,
    RULE_NAME VARCHAR(200),
    RULE_TYPE VARCHAR(50),
    TABLE_NAME VARCHAR(200),
    COLUMN_NAME VARCHAR(200),
    VALIDATION_SQL VARCHAR(10000),
    ERROR_MESSAGE VARCHAR(500),
    SEVERITY VARCHAR(20),
    IS_ACTIVE BOOLEAN DEFAULT TRUE
);

-- Insertar reglas específicas de SEAT
INSERT INTO DEV_SILVER_DB.S_METADATA.TB_DATA_QUALITY_RULES VALUES
('DQ_SEAT_001', 'Kilometraje no puede disminuir', 'ROW', 
 'TB_SERVICE_VISIT_UNIFIED', NULL,
 'SELECT V1.ID_VEHICLE FROM TB_SERVICE_VISIT_UNIFIED V1 JOIN TB_SERVICE_VISIT_UNIFIED V2 ON V1.ID_VEHICLE = V2.ID_VEHICLE WHERE V1.DTE_VISIT < V2.DTE_VISIT AND V1.QTY_KM_VEHICLE > V2.QTY_KM_VEHICLE',
 'Kilometraje disminuyó entre visitas', 'ERROR', TRUE),

('DQ_SEAT_002', 'Coste debe ser positivo', 'COLUMN',
 'TB_SERVICE_VISIT_UNIFIED', 'AMT_COST',
 'SELECT COUNT(*) FROM TB_SERVICE_VISIT_UNIFIED WHERE AMT_COST <= 0 OR AMT_COST IS NULL',
 'Coste debe ser un número positivo', 'ERROR', TRUE),

('DQ_SEAT_003', 'Satisfacción entre 1 y 5', 'COLUMN',
 'TB_SERVICE_VISIT_UNIFIED', 'RAT_SATISFACTION',
 'SELECT COUNT(*) FROM TB_SERVICE_VISIT_UNIFIED WHERE RAT_SATISFACTION NOT BETWEEN 1 AND 5',
 'Satisfacción debe estar entre 1 y 5', 'ERROR', TRUE);
```

### 2.2 Modelo Silver Completo con SCD Type 2

Implementa todas las dimensiones y tablas de hechos con SCD Type 2 donde corresponda.

> ✅ **Entregable**: `02-silver-with-dq.sql` con framework de calidad y modelo Silver.

## 📊 Desafío 3 – Gold con Agregaciones Incrementales y Data Marts

### 3.1 Sistema de Agregaciones Incrementales

Implementa un sistema completo que:

1. **Mantenga control de estado** de agregaciones
2. **Procese solo datos nuevos**
3. **Soporte reprocesamiento** de períodos históricos
4. **Genere métricas de ejecución**

```sql
-- Tabla de control (ya vista en labs anteriores)
-- Implementar stored procedures de agregación incremental

-- Agregación diaria de servicio por modelo
CREATE OR REPLACE PROCEDURE SP_REFRESH_DAILY_SERVICE_BY_MODEL_INCREMENTAL()
RETURNS VARIANT
LANGUAGE SQL
AS
$$
DECLARE
  v_last_date DATE;
  v_rows_processed NUMBER;
  v_result VARIANT;
BEGIN
  -- Obtener última fecha procesada
  SELECT COALESCE(LAST_PROCESSED_DATE, '1900-01-01'::DATE)
  INTO v_last_date
  FROM DEV_GOLD_DB.G_METADATA.TB_AGGREGATION_CONTROL
  WHERE AGGREGATION_NAME = 'DAILY_SERVICE_BY_MODEL';
  
  -- Eliminar registros del período a reprocesar
  DELETE FROM DEV_GOLD_DB.G_SERVICE.TB_DAILY_SERVICE_BY_MODEL
  WHERE DTE_SERVICE_DATE >= v_last_date + 1;
  
  -- Insertar agregaciones incrementales
  INSERT INTO DEV_GOLD_DB.G_SERVICE.TB_DAILY_SERVICE_BY_MODEL (
    DTE_SERVICE_DATE,
    CAT_MODEL,
    TYP_FUEL_TYPE,
    QTY_VISITS,
    QTY_UNIQUE_VEHICLES,
    AMT_TOTAL_COST,
    AMT_AVG_COST,
    AVG_SATISFACTION
  )
  SELECT
    DATE(V.DTE_VISIT) AS DTE_SERVICE_DATE,
    V.CAT_MODEL,
    V.TYP_FUEL_TYPE,
    COUNT(DISTINCT V.ID_VISIT) AS QTY_VISITS,
    COUNT(DISTINCT V.ID_VEHICLE) AS QTY_UNIQUE_VEHICLES,
    SUM(V.AMT_COST) AS AMT_TOTAL_COST,
    AVG(V.AMT_COST) AS AMT_AVG_COST,
    AVG(V.RAT_SATISFACTION) AS AVG_SATISFACTION
  FROM DEV_SILVER_DB.S_SERVICE.TB_SERVICE_VISIT_UNIFIED V
  WHERE DATE(V.DTE_VISIT) > v_last_date
    AND DATE(V.DTE_VISIT) <= CURRENT_DATE()
  GROUP BY DATE(V.DTE_VISIT), V.CAT_MODEL, V.TYP_FUEL_TYPE;
  
  GET DIAGNOSTICS v_rows_processed = ROW_COUNT;
  
  -- Actualizar control
  UPDATE DEV_GOLD_DB.G_METADATA.TB_AGGREGATION_CONTROL
  SET 
    LAST_PROCESSED_DATE = CURRENT_DATE(),
    STATUS = 'SUCCESS',
    ROWS_PROCESSED = v_rows_processed
  WHERE AGGREGATION_NAME = 'DAILY_SERVICE_BY_MODEL';
  
  RETURN OBJECT_CONSTRUCT('status', 'SUCCESS', 'rows_processed', v_rows_processed);
END;
$$;
```

### 3.2 Data Marts Especializados

Crea data marts para diferentes departamentos:

1. **Data Mart de Operaciones** (talleres, eficiencia)
2. **Data Mart de Calidad** (satisfacción, quejas)
3. **Data Mart de Finanzas** (costes, ingresos)

> ✅ **Entregable**: `03-gold-incremental-datamarts.sql` con agregaciones y data marts.

## ⏰ Desafío 4 – Automatización Completa con Tasks

### 4.1 Pipeline Automatizado con Dependencias

Crea un sistema de tasks que:

1. **Ingiera datos** desde múltiples fuentes
2. **Valide calidad** automáticamente
3. **Transforme a Silver** con SCD Type 2
4. **Agregue a Gold** incrementalmente
5. **Genere alertas** si hay problemas

```sql
-- Task 1: Ingestión diaria de talleres
CREATE OR REPLACE TASK TASK_INGEST_WORKSHOP_DATA
WAREHOUSE = 'ETL_WH'
SCHEDULE = 'USING CRON 0 1 * * * UTC'  -- 1 AM UTC diario
AS
BEGIN
    CALL DEV_BRONZE_DB.B_WORKSHOP_SYSTEM.SP_INGEST_WORKSHOP_CSV();
END;

-- Task 2: Validación de calidad (después de ingestión)
CREATE OR REPLACE TASK TASK_RUN_DQ_CHECKS
WAREHOUSE = 'ETL_WH'
AFTER TASK_INGEST_WORKSHOP_DATA
AS
BEGIN
    CALL DEV_SILVER_DB.S_METADATA.SP_RUN_DATA_QUALITY_CHECKS(
        'DEV_BRONZE_DB.B_WORKSHOP_SYSTEM.TB_VISITS_RAW',
        'BATCH_' || TO_CHAR(CURRENT_TIMESTAMP(), 'YYYYMMDDHH24MISS')
    );
END;

-- Task 3: Carga a Silver (después de validación)
CREATE OR REPLACE TASK TASK_LOAD_SILVER
WAREHOUSE = 'ETL_WH'
AFTER TASK_RUN_DQ_CHECKS
AS
BEGIN
    CALL DEV_SILVER_DB.S_SERVICE.SP_LOAD_SERVICE_SILVER_UNIFIED();
END;

-- Task 4: Actualizar dimensiones SCD Type 2
CREATE OR REPLACE TASK TASK_UPDATE_SCD2_DIMENSIONS
WAREHOUSE = 'ETL_WH'
AFTER TASK_LOAD_SILVER
AS
BEGIN
    CALL DEV_SILVER_DB.S_VEHICLE.SP_LOAD_VEHICLE_SCD2(
        'DEV_SILVER_DB.S_SERVICE.TB_SERVICE_VISIT_UNIFIED'
    );
    CALL DEV_SILVER_DB.S_CUSTOMER.SP_LOAD_CUSTOMER_SCD2(
        'DEV_SILVER_DB.S_SERVICE.TB_SERVICE_VISIT_UNIFIED'
    );
END;

-- Task 5: Agregar a Gold
CREATE OR REPLACE TASK TASK_REFRESH_GOLD
WAREHOUSE = 'ETL_WH'
AFTER TASK_UPDATE_SCD2_DIMENSIONS
AS
BEGIN
    CALL DEV_GOLD_DB.G_SERVICE.SP_REFRESH_DAILY_SERVICE_BY_MODEL_INCREMENTAL();
END;

-- Habilitar todas las tasks
ALTER TASK TASK_INGEST_WORKSHOP_DATA RESUME;
ALTER TASK TASK_RUN_DQ_CHECKS RESUME;
ALTER TASK TASK_LOAD_SILVER RESUME;
ALTER TASK TASK_UPDATE_SCD2_DIMENSIONS RESUME;
ALTER TASK TASK_REFRESH_GOLD RESUME;
```

> ✅ **Entregable**: `04-automation-pipeline.sql` con tasks y dependencias.

## 📊 Desafío 5 – Observabilidad y Gobernanza

### 5.1 Dashboard de Métricas Completo

Crea vistas que proporcionen:

1. **Métricas de Pipeline**: estado, tiempos de ejecución, errores
2. **Métricas de Calidad**: pass rate, errores más comunes
3. **Métricas de Negocio**: visitas, costes, satisfacción
4. **Métricas de Rendimiento**: tiempos de consulta, uso de recursos

```sql
-- Vista de salud del pipeline
CREATE OR REPLACE VIEW DEV_GOLD_DB.G_METADATA.V_PIPELINE_HEALTH AS
SELECT
    DATE(INGESTION_TIMESTAMP) AS INGESTION_DATE,
    SOURCE_SYSTEM,
    COUNT(*) AS NUM_BATCHES,
    SUM(CASE WHEN STATUS = 'SUCCESS' THEN 1 ELSE 0 END) AS SUCCESSFUL_BATCHES,
    SUM(CASE WHEN STATUS = 'FAILED' THEN 1 ELSE 0 END) AS FAILED_BATCHES,
    SUM(ROWS_INGESTED) AS TOTAL_ROWS_INGESTED,
    AVG(EXECUTION_TIME_MS) AS AVG_EXECUTION_TIME_MS,
    MAX(EXECUTION_TIME_MS) AS MAX_EXECUTION_TIME_MS
FROM DEV_BRONZE_DB.B_METADATA.TB_INGESTION_LOG
WHERE INGESTION_TIMESTAMP >= DATEADD(DAY, -30, CURRENT_DATE())
GROUP BY DATE(INGESTION_TIMESTAMP), SOURCE_SYSTEM
ORDER BY INGESTION_DATE DESC, SOURCE_SYSTEM;
```

### 5.2 Sistema de Alertas

Implementa lógica de alertas que detecte:

- Batches fallidos consecutivos
- Degradación de calidad de datos
- Retrasos en el pipeline
- Anomalías en métricas de negocio

> ✅ **Entregable**: `05-observability-governance.sql` con vistas y sistema de alertas.

## 🔐 Desafío 6 – Seguridad y Cumplimiento

### 6.1 Políticas de Enmascaramiento

Implementa políticas de enmascaramiento para datos sensibles:

```sql
-- Enmascarar IDs de cliente para roles no autorizados
CREATE OR REPLACE MASKING POLICY MASK_CUSTOMER_ID AS (val NUMBER) 
RETURNS NUMBER ->
CASE
  WHEN CURRENT_ROLE() IN ('ROLE_DATA_ANALYST', 'ROLE_ADMIN') THEN val
  ELSE NULL
END;

-- Aplicar a columnas sensibles (si tienes permisos)
-- ALTER TABLE TB_SERVICE_VISIT_UNIFIED 
-- MODIFY COLUMN ID_CUSTOMER SET MASKING POLICY MASK_CUSTOMER_ID;
```

### 6.2 Auditoría y Trazabilidad

Asegura que todas las tablas tengan campos de auditoría completos y documenta el data lineage.

> ✅ **Entregable**: `06-security-compliance.sql` con políticas de seguridad.

## Entregables

Asegúrate de incluir los siguientes archivos en tu entrega:

* `01-bronze-multi-source.sql` – Arquitectura Bronze multi-fuente
* `02-silver-with-dq.sql` – Modelo Silver con data quality y SCD Type 2
* `03-gold-incremental-datamarts.sql` – Capa Gold con agregaciones incrementales y data marts
* `04-automation-pipeline.sql` – Pipeline automatizado con tasks
* `05-observability-governance.sql` – Sistema de observabilidad y gobernanza
* `06-security-compliance.sql` – Políticas de seguridad y cumplimiento
* `architecture-diagram.png` – Diagrama de la arquitectura completa
* `lab-notes.md` – Documento completo que incluya:
  * Arquitectura diseñada y justificación
  * Decisiones técnicas tomadas
  * Desafíos encontrados y soluciones
  * Métricas de rendimiento y calidad
  * Recomendaciones para producción
  * Plan de mantenimiento y evolución

## 🎉 Conclusión

Has implementado un pipeline completo de extremo a extremo para el servicio postventa de SEAT, desde Bronze hasta Gold, con data quality, automatización, observabilidad y gobernanza. Esta arquitectura está lista para producción y escala a millones de registros.

¡Excelente trabajo!

