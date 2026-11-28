# PSet 2 — Pipeline ELT de datos financieros de AAPL

Proyecto de ingeniería de datos orientado a la construcción de un producto de datos para un sistema de alerta temprana de volatilidad financiera.

El proyecto automatiza la extracción, carga, transformación, validación y consolidación de datos históricos diarios de Apple Inc. (AAPL), utilizando Yahoo Finance como fuente principal, Kestra como orquestador, Snowflake como almacenamiento, dbt para las transformaciones y Apache Spark para construir una One Big Table (OBT).

La OBT constituye el insumo para las posteriores etapas de análisis exploratorio, ingeniería de características y entrenamiento de modelos de Machine Learning.

---

## 1. Arquitectura

El pipeline sigue una arquitectura ELT:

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
      |
      v
EDA / Feature Engineering / Machine Learning
```

Kestra orquesta la ejecución integral del pipeline, incluyendo los reintentos, la programación automática, la validación del calendario bursátil y el manejo global de errores.

Alpha Vantage se utiliza como fuente secundaria para realizar una validación independiente de la concordancia de los datos financieros.

### Componentes principales

| Componente | Responsabilidad |
|---|---|
| Yahoo Finance / yfinance | Fuente principal de datos financieros históricos |
| Alpha Vantage | Fuente alternativa para el contraste de datos |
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

---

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

Los archivos locales de credenciales y los directorios temporales no forman parte del código fuente versionado.

---

## 3. Requisitos previos

Para ejecutar el proyecto se requiere:

- Git.
- Docker Desktop con Docker Compose.
- Python 3.11 para ejecutar los scripts auxiliares.
- Una cuenta activa de Snowflake.
- Permisos suficientes para configurar los recursos requeridos en Snowflake.
- Conexión a Internet.
- Virtualización habilitada y WSL 2, en caso de utilizar Docker Desktop sobre Windows.
- Una API key de Alpha Vantage, únicamente si se desea reproducir la validación independiente de datos.

Las dependencias de ingesta se encuentran definidas en `requirements.txt`.

Las versiones de dbt y Spark están especificadas en sus respectivos Dockerfiles.

### Verificar las instalaciones

```bash
git --version
docker --version
docker compose version
```

En Windows PowerShell:

```powershell
py -3.11 --version
wsl --status
```

En Linux o macOS:

```bash
python3 --version
```

Comprobar que Docker puede ejecutar contenedores:

```bash
docker run --rm hello-world
```

Se recomienda iniciar Docker Desktop antes de ejecutar los comandos de construcción del proyecto.

---

## 4. Clonar el repositorio

```bash
git clone https://github.com/Jusevigo/pset_2.git
cd pset_2
```

Verificar el estado del repositorio:

```bash
git status
git log -1 --oneline
```

Los comandos Docker deben ejecutarse desde la raíz del repositorio, salvo que se indique lo contrario.

---

## 5. Configurar las variables de entorno

El proyecto utiliza variables de entorno para separar las credenciales del código fuente.

### 5.1. Crear el archivo de configuración

Windows PowerShell:

```powershell
if (-not (Test-Path .env)) {
    Copy-Item .env.example .env
}
```

Linux o macOS:

```bash
if [ ! -f .env ]; then
    cp .env.example .env
fi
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

### 5.2. Configuración de Snowflake

| Variable | Descripción |
|---|---|
| SNOWFLAKE_ACCOUNT | Identificador de la cuenta de Snowflake |
| SNOWFLAKE_USER | Usuario de Snowflake |
| SNOWFLAKE_PASSWORD | Contraseña del usuario |
| SNOWFLAKE_ROLE | Rol operativo del proyecto |
| SNOWFLAKE_WAREHOUSE | Warehouse utilizado para el procesamiento |
| SNOWFLAKE_DATABASE | Base de datos del proyecto |
| SNOWFLAKE_SCHEMA | Esquema de entrada |

El identificador de cuenta debe especificarse sin el protocolo HTTPS ni el dominio `snowflakecomputing.com`.

El identificador de cuenta y el nombre de usuario son valores independientes.

### 5.3. Configuración de PostgreSQL y Kestra

| Variable | Descripción |
|---|---|
| POSTGRES_PASSWORD | Contraseña de la base de datos interna de Kestra |
| KESTRA_BASIC_AUTH_USERNAME | Usuario de acceso a la interfaz de Kestra |
| KESTRA_BASIC_AUTH_PASSWORD | Contraseña de acceso a Kestra |

### 5.4. Generar los archivos de configuración

Una vez completado el archivo `.env`, ejecutar:

Windows PowerShell:

```powershell
py -3.11 scripts/prepare_env.py
```

Linux o macOS:

```bash
python3 scripts/prepare_env.py
```

El script valida las variables obligatorias, aplica los valores predeterminados y genera tres archivos de configuración:

| Archivo | Finalidad |
|---|---|
| .env | Variables de entorno para Docker Compose |
| .env_encoded | Secretos de Snowflake codificados en Base64 para Kestra |
| .env_docker | Variables de entorno para la ejecución directa de contenedores mediante Docker CLI |

Resultado esperado:

```text
Archivos de configuración generados correctamente.
.env: creado.
.env_encoded: creado.
.env_docker: creado.
No se han mostrado credenciales.
```

### 5.5. Compatibilidad entre Docker Compose y Docker CLI

Docker Compose y `docker run --env-file` interpretan de manera diferente las comillas utilizadas en los archivos de entorno.

El archivo `.env` conserva las comillas necesarias para la configuración de Docker Compose.

El archivo `.env_docker` contiene los valores sin comillas delimitadoras, evitando que estas sean interpretadas como parte de las credenciales.

Por tanto:

- Docker Compose utiliza `.env`.
- Kestra utiliza los secretos de `.env_encoded`.
- Los comandos directos `docker run --env-file` utilizan `.env_docker`.

Esta separación fue incorporada después de detectar un error de configuración de Snowflake durante la prueba de reproducibilidad en un segundo equipo.

Si se modifican las credenciales, se debe ejecutar nuevamente `prepare_env.py`.

### 5.6. Seguridad de las credenciales

Los tres archivos contienen información sensible y deben mantenerse fuera del repositorio y del contexto de construcción de Docker.

Verificar su exclusión mediante:

```bash
git check-ignore .env .env_encoded .env_docker
```

Resultado esperado:

```text
.env
.env_encoded
.env_docker
```

Base64 es un mecanismo de codificación, no de cifrado.

---

## 6. Inicializar Snowflake

Esta sección es necesaria cuando se configura el proyecto sobre una cuenta de Snowflake que todavía no dispone de los recursos requeridos.

Si los recursos ya existen y se está trasladando el proyecto a otra computadora, no es necesario inicializarlos nuevamente. Se puede utilizar la base de datos existente.

### 6.1. Crear los recursos

Abrir una hoja de trabajo en Snowflake utilizando un rol administrativo con los permisos correspondientes.

Revisar y ejecutar el archivo:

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

### 6.2. Asignar el rol al usuario

Desde una sesión con permisos administrativos:

```sql
USE ROLE ACCOUNTADMIN;

GRANT ROLE PSET2_ROLE TO USER NOMBRE_DE_USUARIO;
```

Reemplazar `NOMBRE_DE_USUARIO` por el usuario correspondiente.

### 6.3. Verificar el contexto operativo

```sql
USE ROLE PSET2_ROLE;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE PSET2_DB;

SHOW SCHEMAS;
```

El rol operativo debe contar con los permisos necesarios para:

- Ejecutar la ingesta.
- Construir los modelos de dbt.
- Ejecutar las pruebas de calidad.
- Leer las tablas dimensionales.
- Construir y publicar la OBT.

---

## 7. Construir y levantar los servicios

### 7.1. Validar Docker Compose

```bash
docker compose config --quiet
```

Si la configuración es válida, el comando finaliza sin mostrar errores.

### 7.2. Construir la imagen de ingesta

```bash
docker build -t pset2-ingesta:1.0 .
```

Esta imagen contiene Python 3.11, las dependencias de ingesta y el código de extracción, diagnóstico y carga de datos.

### 7.3. Construir las imágenes de dbt y Spark

```bash
docker compose build
```

Verificar las imágenes disponibles:

```bash
docker images
```

Las imágenes propias del proyecto son:

| Imagen | Finalidad |
|---|---|
| pset2-ingesta:1.0 | Extracción, diagnóstico y carga de datos |
| pset2-dbt:1.0 | Transformaciones y pruebas de calidad |
| pset2-spark:1.0 | Integración y construcción de la OBT |

Las imágenes también pueden reconstruirse individualmente cuando se modifica su código fuente:

```bash
docker build -t pset2-ingesta:1.0 .
docker build -t pset2-dbt:1.0 ./dbt
docker build -t pset2-spark:1.0 ./spark
```

### 7.4. Verificar la conexión con Snowflake

Antes de levantar la infraestructura, comprobar la configuración de dbt:

```bash
docker run --rm --env-file .env_docker pset2-dbt:1.0 dbt debug --project-dir /usr/app --profiles-dir /usr/app
```

Resultado esperado:

```text
Connection test: [OK connection ok]

All checks passed!
```

Esta comprobación permite verificar la configuración del adaptador, el perfil de dbt y la conexión con Snowflake.

### 7.5. Levantar los servicios

```bash
docker compose up -d
```

Comprobar el estado:

```bash
docker compose ps
```

Los servicios principales son:

| Servicio | Contenedor | Responsabilidad |
|---|---|---|
| PostgreSQL | pset2-postgres | Persistencia interna de Kestra |
| Kestra | pset2-kestra | Orquestación del pipeline |
| dbt | pset2-dbt | Entorno de transformación |
| Spark | pset2-spark | Entorno de procesamiento |

Los cuatro contenedores deben encontrarse activos. PostgreSQL debe superar su comprobación de salud.

Kestra ejecuta las tareas del pipeline mediante contenedores Docker utilizando las imágenes construidas previamente.

### 7.6. Monitorear los recursos

Opcionalmente:

```bash
docker stats --no-stream
```

Este comando permite revisar el consumo de CPU y memoria de los contenedores.

### 7.7. Acceder a Kestra

La interfaz web se encuentra disponible en:

```text
http://localhost:8080
```

Ingresar con las credenciales definidas mediante:

- `KESTRA_BASIC_AUTH_USERNAME`
- `KESTRA_BASIC_AUTH_PASSWORD`

---

## 8. Configurar y ejecutar el flujo en Kestra

### 8.1. Registrar el flujo principal

El flujo principal se encuentra en:

```text
kestra/flows/aapl_ingestion.yml
```

En una instalación nueva de Kestra:

1. Abrir la interfaz web de Kestra.
2. Ingresar a la sección Flows.
3. Seleccionar Create Flow.
4. Copiar el contenido completo de `aapl_ingestion.yml`.
5. Reemplazar el YAML predeterminado del editor.
6. Guardar el flujo.
7. Verificar su topología y configuración.

Las propiedades del flujo son:

| Propiedad | Valor |
|---|---|
| Namespace | pset2 |
| Flow ID | aapl_ingestion |
| Tareas principales | 11 |
| Manejo global de errores | log_pipeline_failure |
| Trigger | daily_schedule |

### 8.2. Parámetros de ejecución

| Parámetro | Valor predeterminado |
|---|---|
| start_date | 2010-07-01 |
| end_date | 2026-10-01 |

La fecha final es exclusiva.

El alcance histórico inicial comprende las sesiones bursátiles entre el 1 de julio de 2010 y el 30 de septiembre de 2026.

Los parámetros permiten realizar cargas históricas y backfills.

### 8.3. Etapas del flujo

| Orden | Tarea | Responsabilidad |
|---|---|---|
| 1 | ingest_aapl | Extracción, diagnóstico y carga RAW mediante MERGE |
| 2 | dbt_debug | Verificación de la conexión con Snowflake |
| 3 | dbt_seed | Carga del calendario bursátil NASDAQ |
| 4 | dbt_test_calendar | Validación del calendario |
| 5 | dbt_run_bronze | Construcción de Bronze |
| 6 | dbt_test_bronze | Validación de conservación de registros |
| 7 | dbt_run_silver | Construcción de Silver |
| 8 | dbt_test_silver | Validación de integridad y reglas financieras |
| 9 | dbt_run_gold | Construcción del modelo estrella |
| 10 | dbt_test_gold | Validación del modelo dimensional |
| 11 | spark_build_obt | Construcción, validación y publicación de la OBT |

### 8.4. Ejecución manual

Desde la interfaz de Kestra:

1. Seleccionar el flujo `pset2.aapl_ingestion`.
2. Presionar Execute.
3. Configurar los parámetros de inicio y fin.
4. Confirmar la ejecución.
5. Supervisar el estado de las tareas.

Una ejecución satisfactoria debe finalizar con las 11 tareas en estado SUCCESS.

Los logs de las tareas permiten revisar los diagnósticos de calidad, los resultados de las pruebas de dbt y las validaciones realizadas por Spark.

### 8.5. Programación automática

El flujo está programado de lunes a viernes a las 18:00, utilizando la zona horaria:

```text
America/Guayaquil
```

Expresión cron:

```text
0 18 * * 1-5
```

La ejecución programada utiliza el inicio histórico del proyecto y la fecha siguiente a la ejecución como límite final exclusivo.

El calendario bursátil permite distinguir las sesiones de negociación de los feriados del mercado.

### 8.6. Idempotencia y backfill

La carga en RAW utiliza MERGE sobre la combinación de símbolo y fecha.

- Los registros existentes se actualizan.
- Los registros nuevos se insertan.
- Los registros históricos que no forman parte de una nueva descarga se conservan.

Esto permite repetir las cargas y ejecutar backfills sin generar registros adicionales para claves existentes.

La estabilidad del número de registros fue comprobada mediante dos ejecuciones consecutivas con los mismos parámetros.

Los valores financieros y los metadatos pueden actualizarse entre ejecuciones, por lo que esta prueba no implica igualdad absoluta de todos los valores almacenados.

### 8.7. Reintentos

Las tareas de ingesta y construcción de modelos dbt incorporan una política de reintentos exponenciales.

| Parámetro | Valor |
|---|---|
| Intervalo inicial | 1 minuto |
| Intervalo máximo | 8 minutos |
| Máximo de intentos configurado | 6 |
| Duración máxima | 30 minutos |

Los reintentos permiten gestionar fallos transitorios de conexión y disponibilidad de los servicios.

Las pruebas de calidad funcionan como puntos de control que interrumpen el pipeline cuando detectan incumplimientos.

### 8.8. Manejo global de errores

El flujo incorpora un bloque global `errors` que ejecuta la tarea `log_pipeline_failure`.

Este mecanismo registra:

- Identificador del flujo.
- Identificador de ejecución.
- Tarea que presentó el fallo.
- Fecha de inicio de la tarea.
- Parámetros de ingesta.
- Mensajes de error disponibles.

El mecanismo fue comprobado mediante una prueba controlada disponible en:

```text
kestra/tests/test_error_handling.yml
```

Para reproducir esta prueba, se debe registrar el flujo de prueba independientemente del flujo principal y ejecutarlo desde Kestra.

El fallo generado en este escenario es intencional y sirve para verificar el funcionamiento del bloque de manejo de errores.

---

## 9. Modelado y almacenamiento de datos

### 9.1. RAW

La ingesta utiliza Yahoo Finance mediante yfinance.

La tabla de entrada es:

```text
PSET2_DB.RAW.AAPL_DAILY
```

Sus variables son:

| Variable | Descripción |
|---|---|
| SYMBOL | Símbolo bursátil |
| DATE | Fecha de negociación |
| OPEN | Precio de apertura |
| HIGH | Precio máximo diario |
| LOW | Precio mínimo diario |
| CLOSE | Precio de cierre |
| ADJ_CLOSE | Precio de cierre ajustado |
| VOLUME | Volumen negociado |
| SOURCE | Fuente de origen |
| INGESTED_AT | Fecha y hora de ingesta |

La extracción utiliza:

```python
auto_adjust=False
keepna=True
```

Los precios históricos OHLC proporcionados por Yahoo Finance reflejan ajustes por splits. El cierre ajustado incorpora adicionalmente ajustes asociados a distribuciones como dividendos.

Los valores faltantes en las variables financieras no se eliminan automáticamente durante la extracción.

Se realizan diagnósticos de calidad y se genera un archivo CSV antes de la carga normal a Snowflake.

La tabla RAW utiliza como grano lógico la combinación:

```text
(SYMBOL, DATE)
```

### 9.2. Bronze

Modelo:

```text
PSET2_DB.BRONZE.BRONZE_AAPL_DAILY
```

Responsabilidades:

- Selección explícita de columnas.
- Estandarización de tipos de datos.
- Conservación de variables financieras.
- Conservación de metadatos.
- Validación de cardinalidad respecto a RAW.

Bronze se materializa como una vista.

### 9.3. Silver

Modelo:

```text
PSET2_DB.SILVER.SILVER_AAPL_DAILY
```

Responsabilidades:

- Normalización del símbolo bursátil.
- Estandarización de campos de texto.
- Validación de campos obligatorios.
- Control del grano acción-fecha.
- Validación de continuidad bursátil.
- Validación de reglas financieras.
- Control del alcance histórico.
- Conservación de cardinalidad respecto a Bronze.

Los valores financieros inválidos no se descartan silenciosamente. Las pruebas de dbt permiten identificarlos y detener las etapas posteriores del procesamiento.

Silver se materializa como una vista.

### 9.4. Gold — Modelo estrella

La capa Gold contiene las dimensiones y la tabla de hechos del proyecto.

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

Los modelos Gold se materializan como tablas.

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

Contiene la identificación de los activos financieros.

| Columna | Descripción |
|---|---|
| SYMBOL_KEY | Clave del activo |
| SYMBOL | Símbolo bursátil |

El universo actual del proyecto está limitado a AAPL.

#### FACT_AAPL_DAILY

Contiene las variables financieras correspondientes a cada sesión bursátil.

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
| INGESTED_AT | Fecha y hora de ingesta |

El grano de la tabla de hechos es una observación por acción y sesión bursátil.

La clave lógica compuesta es:

```text
(DATE_KEY, SYMBOL_KEY)
```

La unicidad del grano y la integridad referencial se verifican mediante pruebas de dbt.

### 9.5. One Big Table — Spark

Spark obtiene las tablas Gold mediante conexiones JDBC.

El proceso realiza las siguientes operaciones:

1. Lectura de `FACT_AAPL_DAILY`.
2. Lectura de `DIM_DATE`.
3. Lectura de `DIM_SYMBOL`.
4. Detección de claves dimensionales huérfanas mediante LEFT ANTI JOIN.
5. Integración mediante INNER JOIN.
6. Validación de cardinalidad.
7. Validación de duplicados.
8. Escritura en una tabla de staging.
9. Validación de los registros escritos en staging.
10. Publicación de la OBT definitiva.
11. Validación posterior a la publicación.

Si se detectan claves huérfanas, se cuantifican los registros afectados, se muestran ejemplos y se interrumpe la construcción.

La tabla definitiva se almacena en:

```text
PSET2_DB.OBT.AAPL_DAILY_OBT
```

### 9.6. Esquema de la OBT

La OBT contiene 19 columnas.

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

La OBT proporciona una estructura desnormalizada que facilita:

- Análisis exploratorio de datos.
- Análisis estadístico.
- Cálculo de retornos financieros.
- Construcción de variables de volatilidad.
- Ingeniería de características temporales y financieras.
- Entrenamiento de modelos predictivos.

El target y las características derivadas se construyen posteriormente durante la etapa de modelado analítico correspondiente al PSet 3.

---

## 10. Calidad de datos y validación de resultados

### 10.1. Diagnósticos durante la ingesta

La ingesta incorpora controles sobre:

- Número de registros descargados.
- Número de fechas distintas.
- Valores faltantes por variable.
- Duplicados en el grano acción-fecha.
- Precios no positivos.
- Volumen negativo o igual a cero.
- Consistencia entre precios OHLC.
- Continuidad de las sesiones bursátiles.
- Eventos de stock splits.
- Balance de registros.

Estos diagnósticos permiten identificar problemas de calidad antes de continuar con las transformaciones.

### 10.2. Calendario bursátil

El calendario de referencia se genera mediante `pandas_market_calendars`, utilizando el calendario NASDAQ.

Script:

```text
scripts/generate_trading_calendar.py
```

Para regenerarlo en Windows:

```powershell
py -3.11 -m pip install -r requirements.txt
py -3.11 scripts/generate_trading_calendar.py
```

En Linux o macOS, utilizando Python 3.11:

```bash
python3 -m pip install -r requirements.txt
python3 scripts/generate_trading_calendar.py
```

Archivo generado:

```text
dbt/seeds/nasdaq_trading_calendar.csv
```

El calendario contiene 4.402 sesiones bursátiles entre el 1 de julio de 2010 y el 31 de diciembre de 2027.

Para el período histórico evaluado contiene 4.087 sesiones esperadas.

Resultados del diagnóstico de referencia:

| Indicador | Resultado |
|---|---:|
| Sesiones esperadas | 4087 |
| Sesiones observadas | 4087 |
| Sesiones coincidentes | 4087 |
| Sesiones faltantes | 0 |
| Sesiones inesperadas | 0 |
| Cobertura | 100 % |

Los controles permiten identificar fechas faltantes, fechas inesperadas y solicitudes fuera de la cobertura temporal declarada del calendario.

Si se amplía la cobertura temporal, se debe regenerar el archivo CSV, actualizar el límite de cobertura del test correspondiente y reconstruir la imagen de dbt.

### 10.3. Validación de stock splits

Durante el período evaluado se identificaron dos splits de AAPL.

| Fecha | Ratio | Retorno observado en CLOSE |
|---|---|---:|
| 2014-06-09 | 7:1 | +1,6001 % |
| 2020-08-31 | 4:1 | +3,3912 % |

Se analizaron ventanas de sesiones alrededor de cada evento.

No se identificaron saltos compatibles con las caídas mecánicas que producirían estos splits sobre precios históricos sin ajustar.

El análisis no elimina observaciones ni realiza ajustes adicionales sobre los datos descargados.

### 10.4. Contraste con una fuente alternativa

Alpha Vantage se utiliza como fuente independiente para evaluar la concordancia de las variables OHLCV.

La validación se realiza mediante:

```text
scripts/validate_source_accuracy.py
```

Configurar la API key como variable de entorno.

Windows PowerShell:

```powershell
$env:ALPHA_VANTAGE_API_KEY = "TU_API_KEY"
```

Linux o macOS:

```bash
export ALPHA_VANTAGE_API_KEY="TU_API_KEY"
```

Instalar las dependencias y ejecutar el script.

Windows:

```powershell
py -3.11 -m pip install -r requirements.txt
py -3.11 scripts/validate_source_accuracy.py
```

Linux o macOS:

```bash
python3 -m pip install -r requirements.txt
python3 scripts/validate_source_accuracy.py
```

La comparación requiere disponer del archivo:

```text
data/raw/aapl_daily.csv
```

Si la ingesta se ejecutó mediante Kestra, el CSV puede recuperarse desde los archivos de salida de la tarea `ingest_aapl` y guardarse en esa ubicación.

El script utiliza el endpoint TIME_SERIES_DAILY de Alpha Vantage.

Tolerancias de comparación:

| Variable | Tolerancia |
|---|---|
| OPEN | 0,01 USD |
| HIGH | 0,01 USD |
| LOW | 0,01 USD |
| CLOSE | 0,01 USD |
| VOLUME | 1 % de diferencia relativa |

Resultados de la evaluación de referencia:

| Indicador | Resultado |
|---|---:|
| Registros de Yahoo Finance | 4087 |
| Registros descargados de Alpha Vantage | 100 |
| Sesiones coincidentes | 60 |
| Fecha inicial de comparación | 2026-07-08 |
| Fecha final de comparación | 2026-09-30 |
| Comparaciones realizadas | 300 |
| Comparaciones dentro de tolerancia | 300 |
| Comparaciones no evaluables | 0 |
| Concordancia | 100 % |

Las evidencias generadas se encuentran en:

```text
docs/quality/source_comparison.csv
docs/quality/source_accuracy_summary.csv
```

Esta validación se ejecuta independientemente del flujo principal para evitar que los límites de consultas de Alpha Vantage afecten la disponibilidad del pipeline.

La concordancia obtenida corresponde a la muestra evaluada y a las tolerancias establecidas. No implica exactitud absoluta sobre la totalidad del histórico.

### 10.5. Pruebas de calidad en dbt

El proyecto incorpora 45 pruebas:

- 34 pruebas genéricas.
- 11 pruebas singulares SQL.

Las pruebas se distribuyen en cuatro puntos de control.

| Punto de control | Número de pruebas |
|---|---:|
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
| assert_bronze_preserves_raw | Validar la cardinalidad respecto a RAW |
| assert_silver_preserves_bronze | Validar la cardinalidad respecto a Bronze |
| assert_silver_grain_unique | Validar el grano acción-fecha |
| assert_silver_prices_positive | Validar precios positivos |
| assert_silver_volume_valid | Validar volumen positivo |
| assert_silver_ohlc_consistency | Validar consistencia financiera de OHLC |
| assert_silver_trading_continuity | Detectar sesiones faltantes e inesperadas |
| assert_silver_historical_scope | Detectar fechas anteriores al alcance histórico |
| assert_fact_grain_unique | Validar la unicidad del grano de Gold |
| assert_fact_preserves_silver | Validar la cardinalidad respecto a Silver |

Las reglas OHLC verifican:

```text
HIGH >= LOW
HIGH >= OPEN
HIGH >= CLOSE
LOW <= OPEN
LOW <= CLOSE
```

Adicionalmente, todos los precios financieros deben ser positivos y el volumen debe ser mayor que cero.

Las pruebas se ejecutan mediante Kestra en los puntos de control correspondientes.

Para consultar las pruebas disponibles:

```bash
docker run --rm --env-file .env_docker pset2-dbt:1.0 dbt ls --project-dir /usr/app --profiles-dir /usr/app --resource-type test --output name
```

### 10.6. Validaciones en Spark

Spark verifica la existencia de las claves dimensionales antes de realizar los INNER JOIN.

Se utiliza LEFT ANTI JOIN para identificar:

- Registros de la tabla de hechos sin correspondencia en DIM_DATE.
- Registros de la tabla de hechos sin correspondencia en DIM_SYMBOL.

Si existen claves huérfanas, se interrumpe la construcción de la OBT.

El proceso también verifica:

- Cardinalidad de la tabla de hechos.
- Cardinalidad después de los joins.
- Unicidad de la clave compuesta.
- Número de registros escritos en staging.
- Número de registros publicados.
- Duplicados en la tabla definitiva.

Se incluye una prueba independiente con datos sintéticos:

```text
spark/tests/test_orphan_keys.py
```

Para ejecutarla:

```bash
docker run --rm --entrypoint /opt/spark/bin/spark-submit pset2-spark:1.0 /opt/spark/tests/test_orphan_keys.py
```

La prueba incluye escenarios con claves válidas y claves huérfanas para comprobar la lógica de detección mediante LEFT ANTI JOIN.

### 10.7. Validación de cardinalidad en Snowflake

Ejecutar la siguiente consulta:

```sql
USE ROLE PSET2_ROLE;

SELECT 'RAW' AS CAPA, COUNT(*) AS TOTAL_REGISTROS
FROM PSET2_DB.RAW.AAPL_DAILY

UNION ALL

SELECT 'BRONZE', COUNT(*)
FROM PSET2_DB.BRONZE.BRONZE_AAPL_DAILY

UNION ALL

SELECT 'SILVER', COUNT(*)
FROM PSET2_DB.SILVER.SILVER_AAPL_DAILY

UNION ALL

SELECT 'GOLD', COUNT(*)
FROM PSET2_DB.GOLD.FACT_AAPL_DAILY

UNION ALL

SELECT 'OBT', COUNT(*)
FROM PSET2_DB.OBT.AAPL_DAILY_OBT;
```

Resultados obtenidos:

| Capa | Total de registros |
|---|---:|
| RAW | 4087 |
| BRONZE | 4087 |
| SILVER | 4087 |
| GOLD | 4087 |
| OBT | 4087 |

La igualdad de cardinalidad demuestra que no se produjeron pérdidas netas de registros durante las transformaciones.

Los controles adicionales de unicidad e integridad referencial complementan esta validación.

### 10.8. Validación del alcance histórico

```sql
USE ROLE PSET2_ROLE;

SELECT
    COUNT(*) AS TOTAL_REGISTROS,
    COUNT(DISTINCT TRADE_DATE) AS FECHAS_DISTINTAS,
    COUNT(DISTINCT SYMBOL) AS ACTIVOS_DISTINTOS,
    MIN(TRADE_DATE) AS FECHA_INICIAL,
    MAX(TRADE_DATE) AS FECHA_FINAL
FROM PSET2_DB.OBT.AAPL_DAILY_OBT;
```

Resultado de referencia:

| Indicador | Resultado |
|---|---|
| Total de registros | 4087 |
| Fechas distintas | 4087 |
| Activos distintos | 1 |
| Fecha inicial | 2010-07-01 |
| Fecha final | 2026-09-30 |

Durante una validación previa se identificó un registro histórico correspondiente al 30 de junio de 2010, fuera del alcance inicial del proyecto.

El registro fue archivado antes de excluirlo de RAW, evitando la eliminación sin respaldo.

Se incorporó posteriormente una prueba de dbt para detectar registros anteriores al inicio histórico establecido.

### 10.9. Validación de duplicados

```sql
USE ROLE PSET2_ROLE;

SELECT
    DATE_KEY,
    SYMBOL_KEY,
    COUNT(*) AS TOTAL
FROM PSET2_DB.OBT.AAPL_DAILY_OBT
GROUP BY
    DATE_KEY,
    SYMBOL_KEY
HAVING COUNT(*) > 1;
```

Resultado esperado:

```text
Query produced no results.
```

La construcción de Spark reportó cero duplicados en la OBT.

### 10.10. Validación de claves dimensionales

```sql
USE ROLE PSET2_ROLE;

SELECT
    COUNT(*) AS TOTAL_FACT,
    COUNT_IF(D.DATE_KEY IS NULL) AS FECHAS_HUERFANAS,
    COUNT_IF(S.SYMBOL_KEY IS NULL) AS SIMBOLOS_HUERFANOS
FROM PSET2_DB.GOLD.FACT_AAPL_DAILY F
LEFT JOIN PSET2_DB.GOLD.DIM_DATE D
    ON F.DATE_KEY = D.DATE_KEY
LEFT JOIN PSET2_DB.GOLD.DIM_SYMBOL S
    ON F.SYMBOL_KEY = S.SYMBOL_KEY;
```

Resultado de referencia:

| Indicador | Resultado |
|---|---:|
| Registros de la tabla de hechos | 4087 |
| Claves de fecha huérfanas | 0 |
| Claves de símbolo huérfanas | 0 |

### 10.11. Validación de variables financieras

```sql
USE ROLE PSET2_ROLE;

SELECT
    COUNT_IF(OPEN_PRICE IS NULL) AS OPEN_NULOS,
    COUNT_IF(HIGH_PRICE IS NULL) AS HIGH_NULOS,
    COUNT_IF(LOW_PRICE IS NULL) AS LOW_NULOS,
    COUNT_IF(CLOSE_PRICE IS NULL) AS CLOSE_NULOS,
    COUNT_IF(ADJ_CLOSE_PRICE IS NULL) AS ADJ_CLOSE_NULOS,
    COUNT_IF(VOLUME IS NULL) AS VOLUME_NULOS,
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
    ) AS OHLC_INCONSISTENTES,
    COUNT_IF(VOLUME <= 0) AS VOLUMEN_INVALIDO
FROM PSET2_DB.OBT.AAPL_DAILY_OBT;
```

Los indicadores reportados en la validación de referencia fueron iguales a cero.

### 10.12. Reproducibilidad en un segundo equipo

El proyecto fue reproducido en un segundo equipo Windows con Docker Desktop y WSL 2.

La prueba comprendió:

1. Instalación y verificación de Git.
2. Clonación del repositorio desde GitHub.
3. Instalación y validación de Docker Desktop.
4. Verificación de Python 3.11.
5. Configuración de las credenciales.
6. Construcción de las imágenes de ingesta, dbt y Spark.
7. Verificación de la conexión con Snowflake.
8. Levantamiento de los cuatro servicios de Docker Compose.
9. Registro del flujo principal desde su archivo YAML.
10. Ejecución integral mediante Kestra.
11. Validación de los resultados en Snowflake.
12. Reejecución del pipeline con los mismos parámetros.

Características del equipo y entorno utilizado:

| Componente | Configuración |
|---|---|
| Sistema operativo | Windows |
| Procesadores lógicos | 8 |
| Memoria RAM | 7,79 GB |
| Docker Engine | 29.9.3 |
| Docker Compose | 5.7.1 |
| Entorno de contenedores | Linux mediante WSL 2 |
| Python local utilizado | 3.11.9 |

Durante la prueba se construyeron las siguientes imágenes:

| Imagen | Tamaño reportado en disco |
|---|---:|
| pset2-ingesta:1.0 | 594 MB |
| pset2-dbt:1.0 | 845 MB |
| pset2-spark:1.0 | 2,19 GB |

Las 11 tareas de Kestra finalizaron satisfactoriamente, incluyendo los bloques de validación de dbt y la construcción de la OBT.

La prueba permitió identificar una incompatibilidad en la interpretación de las comillas de los archivos de entorno por parte de Docker CLI.

El problema fue corregido mediante la generación de un archivo `.env_docker` independiente.

Después de la corrección, la conexión de dbt con Snowflake finalizó satisfactoriamente.

La infraestructura local fue reproducida desde cero, utilizando los recursos existentes en Snowflake. No se realizó una reinstalación independiente de la base de datos en la nube.

### 10.13. Evidencia de idempotencia

Se realizaron dos ejecuciones consecutivas del flujo en el segundo equipo utilizando los mismos parámetros:

```text
start_date: 2010-07-01
end_date:   2026-10-01
```

Ambas ejecuciones finalizaron en estado SUCCESS.

Los conteos obtenidos después de cada ejecución fueron:

| Capa | Primera ejecución | Segunda ejecución | Diferencia |
|---|---:|---:|---:|
| RAW | 4087 | 4087 | 0 |
| BRONZE | 4087 | 4087 | 0 |
| SILVER | 4087 | 4087 | 0 |
| GOLD | 4087 | 4087 | 0 |
| OBT | 4087 | 4087 | 0 |

Resultados principales:

- Ejecución satisfactoria de las 11 tareas.
- Finalización exitosa de los bloques de pruebas de dbt.
- Conservación del 100 % del volumen de registros entre capas.
- Cero duplicados reportados durante la construcción de la OBT.
- Ausencia de crecimiento indebido del número de registros después de la reejecución.

Estos resultados constituyen evidencia de reproducibilidad operativa e idempotencia respecto a la cardinalidad del pipeline.

No se afirma que todos los valores y metadatos sean idénticos entre ejecuciones, dado que el mecanismo MERGE permite actualizar los registros existentes.

---

## 11. Administración de los servicios

### 11.1. Consultar el estado

```bash
docker compose ps
```

### 11.2. Consultar los logs

```bash
docker compose logs kestra
```

Para seguir los logs en tiempo real:

```bash
docker compose logs -f kestra
```

### 11.3. Consultar el consumo de recursos

```bash
docker stats --no-stream
```

### 11.4. Detener los servicios temporalmente

```bash
docker compose stop
```

Para iniciarlos nuevamente:

```bash
docker compose start
```

### 11.5. Detener y eliminar los contenedores

```bash
docker compose down
```

Este comando permite detener la infraestructura local sin eliminar explícitamente los volúmenes persistentes.

No se recomienda utilizar:

```bash
docker compose down -v
```

salvo que se desee eliminar deliberadamente los volúmenes asociados al proyecto, incluyendo la persistencia local de PostgreSQL y Kestra.

Detener la infraestructura local no elimina las tablas almacenadas en Snowflake.

### 11.6. Actualizar el repositorio

Antes de incorporar cambios publicados en GitHub:

```bash
git status
git pull origin main
```

Si existen cambios locales en conflicto, deben resolverse antes de actualizar el repositorio.

Cuando se modifica el código de ingesta:

```bash
docker build -t pset2-ingesta:1.0 .
```

Cuando se modifican los modelos, seeds o pruebas de dbt:

```bash
docker build -t pset2-dbt:1.0 ./dbt
```

Cuando se modifica el procesamiento de Spark:

```bash
docker build -t pset2-spark:1.0 ./spark
```

Cuando se modifica la configuración de Docker Compose:

```bash
docker compose config --quiet
docker compose up -d
```

Cuando se modifica el flujo de Kestra, se debe actualizar su definición YAML desde la interfaz.

Cuando se modifica la configuración de credenciales, se debe ejecutar nuevamente `prepare_env.py` y recrear los servicios que necesiten incorporar los nuevos valores.

---

## 12. Seguridad y consideraciones

### Seguridad

- No versionar los archivos `.env`, `.env_encoded` ni `.env_docker`.
- No incluir contraseñas ni secretos en el código fuente.
- No publicar la API key de Alpha Vantage.
- No compartir capturas que expongan credenciales.
- Base64 no proporciona cifrado de secretos.
- Utilizar un rol operativo específico para el proyecto.
- Limitar los permisos de Snowflake a los recursos necesarios.
- Cada usuario debe configurar sus propias credenciales.
- Evitar almacenar archivos de credenciales en ubicaciones compartidas o sincronizadas sin protección adecuada.

### Consideraciones técnicas

- La disponibilidad de los datos depende de Yahoo Finance.
- El universo actual de activos está limitado a AAPL.
- La frecuencia de los datos es diaria.
- El pipeline utiliza procesamiento batch.
- Los precios históricos pueden experimentar revisiones por parte de la fuente.
- La extracción utiliza `auto_adjust=False` y `keepna=True`.
- Los precios OHLC históricos reflejan ajustes por splits.
- El cierre ajustado incorpora adicionalmente ajustes asociados a dividendos.
- El calendario NASDAQ se obtiene mediante una biblioteca externa y tiene una cobertura temporal definida.
- Alpha Vantage se utiliza para una validación independiente y no constituye una dependencia obligatoria del flujo principal.
- Las pruebas de calidad detienen las etapas posteriores cuando se detectan incumplimientos, pero no implican un rollback global de todas las etapas previamente ejecutadas.
- La validación de cardinalidad debe complementarse con controles de unicidad, integridad referencial y calidad de las variables financieras.
- La prueba de reproducibilidad reutiliza los recursos existentes en Snowflake.
- La evidencia de idempotencia corresponde a la estabilidad del número de registros.
- Los comandos directos mediante `docker run --env-file` deben utilizar `.env_docker`.

### Alcance académico

El PSet 2 comprende:

- Extracción y carga de datos.
- Orquestación del pipeline.
- Diagnóstico de calidad.
- Transformaciones mediante dbt.
- Construcción del modelo estrella.
- Validación de integridad dimensional.
- Construcción de la OBT mediante Spark.
- Contenerización de la infraestructura.
- Pruebas de reproducibilidad e idempotencia.

La OBT constituye el producto de datos que será utilizado por las siguientes etapas del proyecto.

El análisis exploratorio, la ingeniería de características, el entrenamiento y la selección de modelos corresponden al PSet 3.

El despliegue del modelo, la generación de predicciones, la auditoría y el monitoreo en producción corresponden al PSet 4.