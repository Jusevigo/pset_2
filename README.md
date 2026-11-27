
# PSet 2 — Pipeline ELT de datos financieros de AAPL

Proyecto de ingeniería de datos orientado a la construcción de un producto de datos para un sistema de alerta temprana de volatilidad financiera.

El proyecto automatiza la extracción, carga, transformación, validación y consolidación de datos históricos diarios de Apple Inc. (AAPL), utilizando Yahoo Finance como fuente principal, Kestra como orquestador, Snowflake como almacenamiento, dbt para las transformaciones y Apache Spark para construir una One Big Table (OBT).

La OBT constituye el insumo para las posteriores etapas de análisis exploratorio, ingeniería de características y entrenamiento de modelos de Machine Learning.

## 1. Arquitectura

El pipeline implementado sigue una arquitectura ELT:

```text
Yahoo Finance
      |
      v
Python / yfinance
      |
      v
Diagnóstico de calidad de datos
      |
      v
Snowflake - RAW
      |
      v
dbt - BRONZE
      |
      v
Quality Gate - BRONZE
      |
      v
dbt - SILVER
      |
      v
Quality Gate - SILVER
      |
      v
dbt - GOLD (Star Schema)
      |
      v
Quality Gate - GOLD
      |
      v
Apache Spark
      |
      v
Validación de integridad y cardinalidad
      |
      v
Snowflake - OBT
```

Kestra orquesta la ejecución integral del pipeline, incluyendo los reintentos, la programación automática, la validación del calendario bursátil y el manejo global de errores.

### Componentes principales

| Componente | Responsabilidad |
|---|---|
| Yahoo Finance / yfinance | Fuente principal de datos financieros históricos |
| Alpha Vantage | Fuente alternativa para el contraste de exactitud |
| Python 3.11 | Extracción, diagnóstico y carga de datos |
| pandas | Manipulación y validación de datos |
| pandas_market_calendars | Generación y validación del calendario NASDAQ |
| Kestra 2.0.7 | Orquestación, programación y manejo de errores |
| PostgreSQL 18 | Persistencia del estado de Kestra |
| Snowflake | Almacenamiento y procesamiento de datos |
| dbt Core 1.12.7 | Transformaciones SQL y pruebas de calidad |
| dbt Snowflake 1.12.5 | Adaptador de conexión con Snowflake |
| Apache Spark 4.3.0 | Integración de tablas Gold y construcción de la OBT |
| Docker Compose | Administración del entorno de ejecución |

## 2. Estructura del repositorio

```text
.
├── .devcontainer/
│   └── devcontainer.json
├── data/
│   └── raw/
├── dbt/
│   ├── macros/
│   │   └── generate_schema_name.sql
│   ├── models/
│   │   ├── bronze/
│   │   │   └── bronze_aapl_daily.sql
│   │   ├── silver/
│   │   │   ├── silver_aapl_daily.sql
│   │   │   └── schema.yml
│   │   ├── gold/
│   │   │   ├── dimensions/
│   │   │   │   ├── dim_date.sql
│   │   │   │   └── dim_symbol.sql
│   │   │   ├── facts/
│   │   │   │   └── fact_aapl_daily.sql
│   │   │   └── schema.yml
│   │   └── sources.yml
│   ├── seeds/
│   │   ├── nasdaq_trading_calendar.csv
│   │   └── schema.yml
│   ├── tests/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── Dockerfile
├── docs/
│   └── quality/
│       ├── source_comparison.csv
│       └── source_accuracy_summary.csv
├── ingesta/
│   └── ingesta.py
├── kestra/
│   ├── flows/
│   │   └── aapl_ingestion.yml
│   └── tests/
│       └── test_error_handling.yml
├── scripts/
│   ├── initialize_snowflake.sql
│   ├── prepare_env.py
│   ├── generate_trading_calendar.py
│   └── validate_source_accuracy.py
├── spark/
│   ├── jobs/
│   │   └── build_obt.py
│   ├── tests/
│   │   └── test_orphan_keys.py
│   └── Dockerfile
├── .dockerignore
├── .env.example
├── .gitignore
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── README.md
```

Los archivos generados durante la ejecución, las credenciales y los directorios temporales no forman parte del código fuente del proyecto.

## 3. Requisitos previos

Para ejecutar el proyecto se requiere:

- Git.
- Docker Desktop con Docker Compose.
- Python para ejecutar los scripts auxiliares.
- Una cuenta activa de Snowflake con permisos suficientes para configurar los recursos requeridos.
- Conexión a Internet para consultar las fuentes de datos y descargar las dependencias.
- Una API key de Alpha Vantage, únicamente si se desea reproducir la validación independiente de exactitud.

Las dependencias de ingesta se encuentran definidas en `requirements.txt`.

Las versiones de dbt y Spark están especificadas en sus respectivos Dockerfiles.

Se recomienda iniciar Docker Desktop antes de ejecutar los comandos siguientes.

## 4. Clonar el repositorio

```bash
git clone https://github.com/Jusevigo/pset_2.git
cd pset_2
```

Los comandos Docker deben ejecutarse desde la raíz del repositorio, salvo que se indique lo contrario.

## 5. Configurar las variables de entorno

El proyecto utiliza variables de entorno para separar las credenciales del código fuente.

### Crear el archivo de configuración

Windows PowerShell:

```powershell
Copy-Item .env.example .env
```

Linux / macOS:

```bash
cp .env.example .env
```

Completar las variables del archivo `.env`:

```dotenv
SNOWFLAKE_ACCOUNT=
SNOWFLAKE_USER=
SNOWFLAKE_PASSWORD=
SNOWFLAKE_ROLE=PSET2_ROLE
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=PSET2_DB
SNOWFLAKE_SCHEMA=RAW

POSTGRES_PASSWORD=
KESTRA_BASIC_AUTH_USERNAME=admin@kestra.io
KESTRA_BASIC_AUTH_PASSWORD=
```

### Configuración de Snowflake

- `SNOWFLAKE_ACCOUNT`: identificador de la cuenta, sin el protocolo HTTPS ni el dominio snowflakecomputing.com.
- `SNOWFLAKE_USER`: usuario de Snowflake.
- `SNOWFLAKE_PASSWORD`: contraseña del usuario.
- `SNOWFLAKE_ROLE`: rol operativo del proyecto.
- `SNOWFLAKE_WAREHOUSE`: warehouse utilizado para el procesamiento.
- `SNOWFLAKE_DATABASE`: base de datos del proyecto.
- `SNOWFLAKE_SCHEMA`: esquema de entrada.

El identificador de cuenta y el usuario de Snowflake son valores independientes.

### Generar la configuración de secretos

```bash
python scripts/prepare_env.py
```

El script prepara los siguientes archivos:

- `.env`: configuración local de los servicios.
- `.env_encoded`: secretos codificados en Base64 para Kestra.

Base64 es un mecanismo de codificación, no de cifrado. Ambos archivos contienen información sensible y deben mantenerse fuera del repositorio.

### Consideración sobre Docker y las comillas

Docker Compose y el comando `docker run --env-file` pueden interpretar de manera diferente las comillas presentes en los archivos de entorno.

Para ejecutar directamente un contenedor con `docker run --env-file .env`, comprobar que valores como `SNOWFLAKE_ACCOUNT` no contengan comillas literales.

Ejemplo:

```dotenv
SNOWFLAKE_ACCOUNT=ORGANIZACION-CUENTA
```

Si Snowflake devuelve un error de configuración 251007 relacionado con caracteres inválidos en el identificador de cuenta, revisar primero el formato de esta variable.

## 6. Inicializar Snowflake

Abrir una hoja de trabajo en Snowflake utilizando un rol administrativo con los permisos correspondientes.

Ejecutar el contenido completo del archivo:

```text
scripts/initialize_snowflake.sql
```

Los recursos utilizados por el proyecto son:

| Recurso | Nombre |
|---|---|
| Rol operativo | PSET2_ROLE |
| Warehouse | COMPUTE_WH |
| Base de datos | PSET2_DB |
| Esquema de ingesta | RAW |
| Esquema Bronze | BRONZE |
| Esquema Silver | SILVER |
| Esquema Gold | GOLD |
| Esquema OBT | OBT |
| Tabla de entrada | RAW.AAPL_DAILY |

Los recursos de almacenamiento y transformación se inicializan mediante el script SQL y las etapas correspondientes del pipeline.

### Asignar el rol al usuario

Desde una sesión con permisos administrativos:

```sql
USE ROLE ACCOUNTADMIN;

GRANT ROLE PSET2_ROLE TO USER NOMBRE_DE_USUARIO;
```

Reemplazar `NOMBRE_DE_USUARIO` por el usuario correspondiente.

Verificar el contexto operativo:

```sql
USE ROLE PSET2_ROLE;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE PSET2_DB;

SHOW SCHEMAS;
```

El rol operativo debe contar con los permisos necesarios para ejecutar la ingesta, construir los modelos de dbt y publicar la OBT.

## 7. Construir y levantar los servicios

Validar primero la configuración de Docker Compose:

```bash
docker compose config --quiet
```

Construir la imagen de ingesta:

```bash
docker build -t pset2-ingesta:1.0 .
```

Construir las imágenes gestionadas por Docker Compose:

```bash
docker compose build
```

Levantar los servicios:

```bash
docker compose up -d
```

Comprobar el estado de los contenedores:

```bash
docker compose ps
```

Las imágenes propias utilizadas por el pipeline son:

| Imagen | Finalidad |
|---|---|
| pset2-ingesta:1.0 | Extracción y carga de datos |
| pset2-dbt:1.0 | Transformaciones y pruebas |
| pset2-spark:1.0 | Construcción de la OBT |

Las imágenes también pueden reconstruirse individualmente cuando se modifica su código fuente.

```bash
docker build -t pset2-dbt:1.0 ./dbt
docker build -t pset2-spark:1.0 ./spark
```

### Acceso a Kestra

La interfaz web se encuentra disponible en:

```text
http://localhost:8080
```

Ingresar con las credenciales definidas en:

- `KESTRA_BASIC_AUTH_USERNAME`
- `KESTRA_BASIC_AUTH_PASSWORD`

### Verificar la conexión de dbt

```bash
docker run --rm --env-file .env pset2-dbt:1.0 dbt debug --project-dir /usr/app --profiles-dir /usr/app
```

Resultado esperado:

```text
All checks passed!
```

## 8. Configurar y ejecutar el flujo en Kestra

El flujo principal se encuentra en:

```text
kestra/flows/aapl_ingestion.yml
```

Para registrarlo:

1. Abrir la interfaz web de Kestra.
2. Acceder a la sección Flows.
3. Importar el archivo `aapl_ingestion.yml`.
4. Verificar el namespace `pset2`.
5. Verificar el identificador `aapl_ingestion`.
6. Guardar el flujo.
7. Ejecutar manualmente o habilitar su programación automática.

### Parámetros de ejecución

| Parámetro | Valor predeterminado |
|---|---|
| start_date | 2010-07-01 |
| end_date | 2026-10-01 |

La fecha final es exclusiva.

El alcance histórico inicial comprende las sesiones bursátiles entre el 1 de julio de 2010 y el 30 de septiembre de 2026.

Los parámetros permiten realizar cargas históricas y backfills.

### Etapas del flujo

| Orden | Tarea | Responsabilidad |
|---|---|---|
| 1 | ingest_aapl | Extracción, diagnóstico de calidad y carga RAW mediante MERGE |
| 2 | dbt_debug | Verificación de la conexión |
| 3 | dbt_seed | Carga del calendario bursátil NASDAQ |
| 4 | dbt_test_calendar | Validación del calendario |
| 5 | dbt_run_bronze | Construcción de Bronze |
| 6 | dbt_test_bronze | Validación de conservación de registros |
| 7 | dbt_run_silver | Construcción de Silver |
| 8 | dbt_test_silver | Validación de reglas de dominio financiero |
| 9 | dbt_run_gold | Construcción del modelo estrella |
| 10 | dbt_test_gold | Validación del modelo dimensional |
| 11 | spark_build_obt | Construcción, validación y publicación de la OBT |

### Programación automática

El flujo está programado de lunes a viernes a las 18:00, utilizando la zona horaria:

```text
America/Guayaquil
```

Expresión cron:

```text
0 18 * * 1-5
```

La ejecución programada utiliza el inicio histórico del proyecto y la fecha siguiente a la ejecución como límite final exclusivo.

El calendario bursátil permite distinguir los días de mercado de los feriados.

### Idempotencia y backfill

La carga en RAW utiliza MERGE sobre la combinación de símbolo y fecha.

- Los registros existentes se actualizan.
- Los registros nuevos se insertan.
- Los registros históricos que no forman parte de una nueva descarga se conservan.

Esto permite repetir cargas y ejecutar backfills sin generar nuevas filas para claves existentes.

### Reintentos

Las tareas de ingesta y construcción de modelos dbt incorporan una política de reintentos exponenciales:

| Parámetro | Valor |
|---|---|
| Intervalo inicial | 1 minuto |
| Intervalo máximo | 8 minutos |
| Máximo de intentos | 6 |
| Duración máxima | 30 minutos |

Las pruebas de calidad funcionan como puntos de control que interrumpen el pipeline cuando detectan incumplimientos.

### Manejo de errores

Se incorpora un bloque global `errors` que registra:

- Identificador del flujo.
- Identificador de ejecución.
- Tarea que presentó el fallo.
- Fecha de ejecución.
- Parámetros de ingesta.
- Mensajes de error disponibles.

El mecanismo fue comprobado mediante una prueba controlada disponible en:

```text
kestra/tests/test_error_handling.yml
```

El flujo de prueba debe importarse independientemente del flujo principal si se desea reproducir el escenario de fallo.

## 9. Modelado y almacenamiento de datos

### RAW

La ingesta utiliza Yahoo Finance mediante yfinance.

Las variables financieras extraídas son:

| Variable | Descripción |
|---|---|
| OPEN | Precio de apertura |
| HIGH | Precio máximo diario |
| LOW | Precio mínimo diario |
| CLOSE | Precio de cierre |
| ADJ_CLOSE | Precio de cierre ajustado |
| VOLUME | Volumen negociado |

Adicionalmente, se conservan el símbolo, la fecha de negociación, la fuente y la fecha de ingesta.

La extracción utiliza `auto_adjust=False` y `keepna=True`.

Yahoo Finance proporciona precios históricos que incorporan ajustes por splits. El cierre ajustado incorpora además los ajustes correspondientes a distribuciones como dividendos.

Los valores faltantes en las variables financieras no se eliminan automáticamente durante la extracción.

Se generan diagnósticos de calidad y un archivo CSV como parte de la ingesta.

### Bronze

Modelo:

```text
PSET2_DB.BRONZE.BRONZE_AAPL_DAILY
```

Responsabilidades:

- Selección explícita de columnas.
- Estandarización de tipos de datos.
- Conservación de las variables financieras y metadatos.
- Validación de cardinalidad respecto a RAW.

Bronze se materializa como una vista.

### Silver

Modelo:

```text
PSET2_DB.SILVER.SILVER_AAPL_DAILY
```

Responsabilidades:

- Normalización del símbolo.
- Estandarización de campos de texto.
- Validación de campos obligatorios.
- Control del grano acción-fecha.
- Validación de continuidad bursátil.
- Validación de reglas financieras.
- Control del alcance histórico.
- Conservación de cardinalidad respecto a Bronze.

Los valores financieros inválidos no se descartan silenciosamente. Los tests de dbt permiten identificarlos y detener el procesamiento.

Silver se materializa como una vista.

### Gold — Modelo estrella

La capa Gold se materializa mediante tablas dimensionales.

```text
          DIM_DATE
              |
              | 1:N
              |
       FACT_AAPL_DAILY
              |
              | N:1
              |
          DIM_SYMBOL
```

#### DIM_DATE

Contiene los atributos temporales asociados a las sesiones bursátiles.

| Columna | Descripción |
|---|---|
| DATE_KEY | Clave de fecha |
| FULL_DATE | Fecha de negociación |
| CALENDAR_YEAR | Año |
| CALENDAR_QUARTER | Trimestre |
| MONTH_NUMBER | Número de mes |
| MONTH_NAME | Nombre del mes |
| DAY_OF_MONTH | Día del mes |
| DAY_OF_WEEK_ISO | Número de día de la semana |
| DAY_NAME | Nombre del día |

#### DIM_SYMBOL

| Columna | Descripción |
|---|---|
| SYMBOL_KEY | Clave del activo |
| SYMBOL | Símbolo bursátil |

#### FACT_AAPL_DAILY

| Columna | Descripción |
|---|---|
| DATE_KEY | Clave hacia DIM_DATE |
| SYMBOL_KEY | Clave hacia DIM_SYMBOL |
| OPEN_PRICE | Precio de apertura |
| HIGH_PRICE | Precio máximo |
| LOW_PRICE | Precio mínimo |
| CLOSE_PRICE | Precio de cierre |
| ADJ_CLOSE_PRICE | Precio de cierre ajustado |
| VOLUME | Volumen negociado |
| SOURCE | Fuente de origen |
| INGESTED_AT | Fecha de ingesta |

El grano de la tabla de hechos es una observación por acción y sesión bursátil.

La clave lógica compuesta es:

```text
(DATE_KEY, SYMBOL_KEY)
```

La unicidad y las relaciones se verifican mediante pruebas de calidad.

### One Big Table — Spark

Spark obtiene las tablas Gold mediante conexiones JDBC y realiza INNER JOIN sobre las claves `DATE_KEY` y `SYMBOL_KEY`.

Antes de realizar los joins, utiliza LEFT ANTI JOIN para detectar claves huérfanas respecto a las dimensiones de fecha y símbolo.

Si se detectan registros huérfanos, se cuantifican las observaciones afectadas, se muestran ejemplos y se interrumpe la construcción.

Adicionalmente, se verifica:

- Conservación de cardinalidad respecto a la tabla de hechos.
- Ausencia de duplicados en el grano compuesto.
- Cardinalidad de la tabla de staging.
- Cardinalidad de la tabla definitiva.
- Unicidad de las claves después de la publicación.

La tabla resultante se almacena en:

```text
PSET2_DB.OBT.AAPL_DAILY_OBT
```

La OBT contiene 19 columnas:

| Columna | Tipo |
|---|---|
| DATE_KEY | NUMBER |
| TRADE_DATE | DATE |
| CALENDAR_YEAR | NUMBER |
| CALENDAR_QUARTER | NUMBER |
| MONTH_NUMBER | NUMBER |
| MONTH_NAME | VARCHAR |
| DAY_OF_MONTH | NUMBER |
| DAY_OF_WEEK_ISO | NUMBER |
| DAY_NAME | VARCHAR |
| SYMBOL_KEY | NUMBER |
| SYMBOL | VARCHAR |
| CLOSE_PRICE | FLOAT |
| SOURCE | VARCHAR |
| INGESTED_AT | TIMESTAMP_NTZ |
| OPEN_PRICE | FLOAT |
| HIGH_PRICE | FLOAT |
| LOW_PRICE | FLOAT |
| ADJ_CLOSE_PRICE | FLOAT |
| VOLUME | NUMBER |

### Uso del modelo estrella y de la OBT

El modelo estrella permite ejecutar consultas analíticas, agregaciones temporales y análisis comparativos entre activos mediante una estructura dimensional reutilizable.

La OBT proporciona una estructura desnormalizada para facilitar el análisis exploratorio, la ingeniería de características y el entrenamiento de modelos predictivos.

El target y las características derivadas se construyen posteriormente durante la etapa de modelado analítico.

## 10. Calidad de datos y validación de resultados

### 10.1. Diagnósticos durante la ingesta

La ingesta incorpora controles sobre:

- Número de registros descargados.
- Fechas distintas.
- Valores faltantes por variable.
- Duplicados en el grano acción-fecha.
- Precios no positivos.
- Volumen no positivo.
- Consistencia entre precios OHLC.
- Continuidad de las sesiones bursátiles.
- Eventos de stock splits.
- Balance de registros.

### 10.2. Calendario bursátil

El calendario se genera mediante `pandas_market_calendars`, utilizando el calendario NASDAQ.

Script:

```text
scripts/generate_trading_calendar.py
```

Para regenerarlo:

```bash
python -m pip install -r requirements.txt
python scripts/generate_trading_calendar.py
```

Archivo generado:

```text
dbt/seeds/nasdaq_trading_calendar.csv
```

El calendario contiene 4.402 sesiones bursátiles entre el 01/07/2010 y el 31/12/2027.

Para el período histórico evaluado contiene 4.087 sesiones esperadas.

El control permite identificar:

- Sesiones faltantes.
- Sesiones inesperadas.
- Solicitudes fuera de la cobertura declarada del calendario.

Si se amplía la cobertura temporal, debe regenerarse el calendario, actualizarse su límite de cobertura en el test correspondiente y reconstruirse la imagen de dbt.

### 10.3. Validación de stock splits

Durante el período evaluado se identificaron dos splits de AAPL:

| Fecha | Ratio | Rendimiento diario observado en CLOSE |
|---|---|---|
| 2014-06-09 | 7:1 | +1,6001 % |
| 2020-08-31 | 4:1 | +3,3912 % |

No se identificaron saltos compatibles con las caídas mecánicas que producirían estos splits sobre precios históricos sin ajustar.

Se revisaron ventanas de sesiones alrededor de cada evento.

El análisis no elimina observaciones ni realiza ajustes adicionales sobre los precios descargados.

### 10.4. Contraste con una fuente alternativa

Alpha Vantage se utiliza como fuente independiente para evaluar la concordancia de los datos OHLCV.

La validación se realiza mediante:

```text
scripts/validate_source_accuracy.py
```

Configurar la API key como variable de entorno.

Windows PowerShell:

```powershell
$env:ALPHA_VANTAGE_API_KEY = "TU_API_KEY"
```

Linux / macOS:

```bash
export ALPHA_VANTAGE_API_KEY="TU_API_KEY"
```

Ejecutar:

```bash
python -m pip install -r requirements.txt
python scripts/validate_source_accuracy.py
```

La comparación requiere disponer del CSV de Yahoo Finance en `data/raw/aapl_daily.csv`.

Si la ingesta se ejecutó mediante Kestra, el CSV puede recuperarse de los archivos de salida de la tarea `ingest_aapl` y guardarse en esa ubicación.

El script utiliza el endpoint TIME_SERIES_DAILY de Alpha Vantage.

Tolerancias de comparación:

| Variable | Tolerancia |
|---|---|
| OPEN | 0,01 USD |
| HIGH | 0,01 USD |
| LOW | 0,01 USD |
| CLOSE | 0,01 USD |
| VOLUME | 1 % de diferencia relativa |

Resultados de la evaluación realizada:

| Indicador | Resultado |
|---|---|
| Sesiones coincidentes | 60 |
| Período comparado | 08/07/2026 - 30/09/2026 |
| Comparaciones realizadas | 300 |
| Comparaciones dentro de tolerancia | 300 |
| Comparaciones no evaluables | 0 |
| Concordancia | 100 % |

Las evidencias se encuentran en:

```text
docs/quality/source_comparison.csv
docs/quality/source_accuracy_summary.csv
```

Esta validación se ejecuta independientemente del flujo principal para evitar que los límites de consultas de Alpha Vantage afecten la disponibilidad del pipeline.

El resultado demuestra concordancia dentro de las tolerancias establecidas para la muestra evaluada. No demuestra exactitud absoluta sobre la totalidad del histórico.

### 10.5. Pruebas de calidad en dbt

El proyecto incorpora 45 pruebas:

- 34 pruebas genéricas.
- 11 pruebas singulares SQL.

Las pruebas se distribuyen en cuatro puntos de control:

| Punto de control | Número de pruebas |
|---|---|
| Calendario bursátil | 3 |
| Bronze | 1 |
| Silver | 18 |
| Gold | 23 |
| Total | 45 |

Las pruebas genéricas incluyen:

- `not_null`
- `unique`
- `accepted_values`
- `relationships`

Las pruebas singulares incluyen:

| Prueba | Finalidad |
|---|---|
| assert_calendar_coverage | Validar la cobertura temporal declarada del calendario |
| assert_bronze_preserves_raw | Conservar la cardinalidad de RAW |
| assert_silver_preserves_bronze | Conservar la cardinalidad de Bronze |
| assert_silver_grain_unique | Validar el grano acción-fecha |
| assert_silver_prices_positive | Validar precios positivos |
| assert_silver_volume_valid | Validar volumen positivo |
| assert_silver_ohlc_consistency | Validar consistencia financiera de OHLC |
| assert_silver_trading_continuity | Detectar sesiones faltantes e inesperadas dentro de la ventana |
| assert_silver_historical_scope | Detectar fechas anteriores al alcance histórico |
| assert_fact_grain_unique | Validar la unicidad del grano de Gold |
| assert_fact_preserves_silver | Conservar la cardinalidad de Silver |

Las reglas OHLC verifican que:

```text
HIGH >= LOW
HIGH >= OPEN
HIGH >= CLOSE
LOW <= OPEN
LOW <= CLOSE
```

Para listar las pruebas disponibles:

```bash
docker run --rm --env-file .env pset2-dbt:1.0 dbt ls --project-dir /usr/app --profiles-dir /usr/app --resource-type test --output name
```

Para ejecutar específicamente las pruebas de Silver:

```bash
docker run --rm --env-file .env pset2-dbt:1.0 dbt test --project-dir /usr/app --profiles-dir /usr/app --select silver_aapl_daily --exclude assert_fact_preserves_silver
```

Este comando utiliza las fechas históricas predeterminadas de las pruebas.

En la ejecución integral validada, las 18 pruebas de Silver finalizaron correctamente:

```text
PASS=18 WARN=0 ERROR=0 SKIP=0 TOTAL=18
```

### 10.6. Pruebas de integridad referencial en Spark

Se implementó una prueba sintética para verificar la detección de claves huérfanas mediante LEFT ANTI JOIN.

Archivo:

```text
spark/tests/test_orphan_keys.py
```

Ejecutar:

```bash
docker run --rm --entrypoint /opt/spark/bin/spark-submit pset2-spark:1.0 /opt/spark/tests/test_orphan_keys.py
```

Resultados obtenidos:

| Escenario | Huérfanos de fecha | Huérfanos de símbolo |
|---|---|---|
| Datos válidos | 0 | 0 |
| Datos con inconsistencias | 2 | 2 |

Ambos escenarios superaron las comprobaciones establecidas.

La prueba verifica la lógica de detección de huérfanos mediante datos sintéticos, sin modificar las tablas de Snowflake.

### 10.7. Incidencia de alcance histórico

Durante la validación integral se identificó un registro correspondiente al 30/06/2010, anterior al inicio histórico del proyecto.

La observación provenía de una ejecución anterior y permanecía almacenada debido al comportamiento incremental del MERGE.

| Indicador | Resultado |
|---|---|
| Registros antes de la corrección | 4.088 |
| Registros dentro del alcance | 4.087 |
| Registros fuera del alcance | 1 |
| Porcentaje fuera del alcance | 0,0245 % |

El registro fue respaldado en:

```text
PSET2_DB.RAW.AAPL_DAILY_EXCLUDED
```

Se conservaron sus valores originales, la fecha de ingesta, la fecha de exclusión y el motivo:

```text
OUTSIDE_PROJECT_DATE_RANGE
```

Posteriormente, se retiró de la tabla RAW mediante una operación controlada y se reconstruyeron las capas derivadas.

Para prevenir futuras incidencias se incorporó la prueba:

```text
assert_silver_historical_scope
```

Esta prueba verifica que no existan observaciones anteriores al 01/07/2010, independientemente de la ventana de ingesta solicitada.

La exclusión corresponde a una corrección del alcance temporal, no a una inconsistencia en los precios financieros.

La tabla de respaldo fue creada como parte de la resolución de esta incidencia y no constituye un requisito para ejecutar el pipeline desde una cuenta nueva.

### 10.8. Validación final en Snowflake

La ejecución integral del flujo finalizó correctamente con las once tareas de Kestra en estado satisfactorio.

La cardinalidad final fue:

| Capa | Total de registros |
|---|---|
| RAW | 4.087 |
| Bronze | 4.087 |
| Silver | 4.087 |
| Gold - Fact | 4.087 |
| OBT | 4.087 |

Se verificó una conservación del 100 % de la cardinalidad entre las capas.

Resultados finales:

| Indicador | Resultado |
|---|---|
| Registros OBT | 4.087 |
| Columnas | 19 |
| Activos financieros | 1 |
| Fecha inicial | 2010-07-01 |
| Fecha final | 2026-09-30 |
| Sesiones esperadas | 4.087 |
| Sesiones observadas | 4.087 |
| Sesiones faltantes | 0 |
| Sesiones inesperadas | 0 |
| Cobertura del calendario | 100 % |
| Duplicados o claves nulas | 0 |
| Registros con nulos financieros | 0 |
| Precios inválidos | 0 |
| Inconsistencias OHLC | 0 |
| Volumen inválido | 0 |
| Huérfanos de fecha | 0 |
| Huérfanos de símbolo | 0 |
| Registros fuera del alcance histórico | 0 |

### 10.9. Consultas de validación

#### Consultar la OBT

```sql
USE ROLE PSET2_ROLE;

SELECT *
FROM PSET2_DB.OBT.AAPL_DAILY_OBT
ORDER BY TRADE_DATE DESC
LIMIT 10;
```

#### Verificar la cardinalidad entre capas

```sql
USE ROLE PSET2_ROLE;

SELECT 'RAW' AS CAPA, COUNT(*) AS TOTAL
FROM PSET2_DB.RAW.AAPL_DAILY

UNION ALL

SELECT 'BRONZE', COUNT(*)
FROM PSET2_DB.BRONZE.BRONZE_AAPL_DAILY

UNION ALL

SELECT 'SILVER', COUNT(*)
FROM PSET2_DB.SILVER.SILVER_AAPL_DAILY

UNION ALL

SELECT 'GOLD - FACT', COUNT(*)
FROM PSET2_DB.GOLD.FACT_AAPL_DAILY

UNION ALL

SELECT 'OBT', COUNT(*)
FROM PSET2_DB.OBT.AAPL_DAILY_OBT;
```

#### Verificar la calidad de la OBT

```sql
USE ROLE PSET2_ROLE;

SELECT
    COUNT(*) AS TOTAL_REGISTROS,
    COUNT(DISTINCT TRADE_DATE) AS FECHAS_DISTINTAS,
    COUNT(DISTINCT SYMBOL) AS TOTAL_SIMBOLOS,
    MIN(TRADE_DATE) AS FECHA_INICIAL,
    MAX(TRADE_DATE) AS FECHA_FINAL,

    COUNT(*) - COUNT(DISTINCT DATE_KEY, SYMBOL_KEY)
        AS DUPLICADOS_O_CLAVES_NULAS,

    COUNT_IF(TRADE_DATE < '2010-07-01')
        AS FUERA_DEL_ALCANCE,

    COUNT_IF(
        OPEN_PRICE IS NULL
        OR HIGH_PRICE IS NULL
        OR LOW_PRICE IS NULL
        OR CLOSE_PRICE IS NULL
        OR ADJ_CLOSE_PRICE IS NULL
        OR VOLUME IS NULL
    ) AS REGISTROS_CON_NULOS,

    COUNT_IF(
        OPEN_PRICE <= 0
        OR HIGH_PRICE <= 0
        OR LOW_PRICE <= 0
        OR CLOSE_PRICE <= 0
        OR ADJ_CLOSE_PRICE <= 0
    ) AS PRECIOS_INVALIDOS,

    COUNT_IF(
        HIGH_PRICE < LOW_PRICE
        OR HIGH_PRICE < OPEN_PRICE
        OR HIGH_PRICE < CLOSE_PRICE
        OR LOW_PRICE > OPEN_PRICE
        OR LOW_PRICE > CLOSE_PRICE
    ) AS INCONSISTENCIAS_OHLC,

    COUNT_IF(VOLUME <= 0) AS VOLUMEN_INVALIDO

FROM PSET2_DB.OBT.AAPL_DAILY_OBT;
```

#### Verificar la integridad referencial de Gold

```sql
USE ROLE PSET2_ROLE;

SELECT
    COUNT(*) AS TOTAL_FACT,
    COUNT_IF(d.DATE_KEY IS NULL) AS HUERFANOS_FECHA,
    COUNT_IF(s.SYMBOL_KEY IS NULL) AS HUERFANOS_SIMBOLO
FROM PSET2_DB.GOLD.FACT_AAPL_DAILY f
LEFT JOIN PSET2_DB.GOLD.DIM_DATE d
    ON f.DATE_KEY = d.DATE_KEY
LEFT JOIN PSET2_DB.GOLD.DIM_SYMBOL s
    ON f.SYMBOL_KEY = s.SYMBOL_KEY;
```

#### Verificar la continuidad histórica

```sql
USE ROLE PSET2_ROLE;

WITH EXPECTED AS (
    SELECT TRADE_DATE
    FROM PSET2_DB.BRONZE.NASDAQ_TRADING_CALENDAR
    WHERE TRADE_DATE >= '2010-07-01'
      AND TRADE_DATE < '2026-10-01'
),

OBSERVED AS (
    SELECT DISTINCT TRADE_DATE
    FROM PSET2_DB.OBT.AAPL_DAILY_OBT
    WHERE SYMBOL = 'AAPL'
)

SELECT
    COUNT_IF(e.TRADE_DATE IS NOT NULL)
        AS SESIONES_ESPERADAS,

    COUNT_IF(o.TRADE_DATE IS NOT NULL)
        AS SESIONES_OBSERVADAS,

    COUNT_IF(o.TRADE_DATE IS NULL)
        AS SESIONES_FALTANTES,

    COUNT_IF(e.TRADE_DATE IS NULL)
        AS SESIONES_INESPERADAS

FROM EXPECTED e
FULL OUTER JOIN OBSERVED o
    ON e.TRADE_DATE = o.TRADE_DATE;
```

Esta consulta corresponde al alcance histórico evaluado. Si el producto incorpora nuevas sesiones, debe actualizarse el límite final esperado.

#### Consultar la estructura final

```sql
USE ROLE PSET2_ROLE;

DESCRIBE TABLE PSET2_DB.OBT.AAPL_DAILY_OBT;
```

### 10.10. Estado de reproducibilidad

Se verificó satisfactoriamente:

- Construcción de las imágenes de ingesta, dbt y Spark.
- Ejecución de los servicios Docker.
- Conexión con Snowflake.
- Ejecución integral del flujo en Kestra.
- Disponibilidad de las 45 pruebas de dbt.
- Ejecución de las 18 pruebas de Silver sin errores.
- Pruebas sintéticas de integridad referencial en Spark.
- Publicación y validación de la OBT definitiva.

La demostración de reproducibilidad desde una instalación completamente limpia, utilizando la versión corregida del proyecto, se completará durante la presentación integral del PSet 4.

## 11. Detener los servicios

Para detener los contenedores:

```bash
docker compose down
```

Este comando conserva los volúmenes persistentes de Docker.

No utilizar:

```bash
docker compose down -v
```

Salvo que se desee eliminar también los volúmenes y el estado local asociado.

Detener los contenedores no elimina los datos almacenados en Snowflake.

Para evitar consumo innecesario de recursos, verificar la configuración de suspensión automática del warehouse.

## 12. Seguridad, limitaciones y consideraciones

### Seguridad

- No publicar los archivos `.env` ni `.env_encoded`.
- No incluir contraseñas o API keys en el código fuente.
- Utilizar credenciales propias de Snowflake y Alpha Vantage.
- Ejecutar las operaciones habituales mediante el rol PSET2_ROLE.
- Recordar que Base64 no constituye un mecanismo de cifrado.

### Limitaciones

- El alcance actual comprende un único activo financiero: AAPL.
- La disponibilidad de Yahoo Finance y Alpha Vantage depende de proveedores externos.
- El contraste con Alpha Vantage corresponde a una muestra de 60 sesiones y no a todo el histórico.
- El calendario bursátil debe actualizarse cuando se amplíe su cobertura.
- Los controles de cardinalidad deben complementarse con pruebas de unicidad, continuidad e integridad referencial.
- Las cifras históricas pueden variar si el proveedor realiza revisiones o ajustes retrospectivos.
- La prueba sintética de Spark verifica la lógica de detección de huérfanos, sin introducir datos inválidos en Snowflake.
- La reproducibilidad integral desde una instalación limpia de la versión corregida se encuentra pendiente de demostración.
- El proyecto no incluye todavía el entrenamiento ni el despliegue de modelos predictivos, correspondientes a los siguientes PSets.

---

**Proyecto académico — Maestría en Ciencia de Datos**

**Universidad San Francisco de Quito (USFQ)**

**PSet 2 — Ingeniería de Datos**
