# 🏭 IoT Medallion Pipeline — Apache Airflow DAG

> **Autor:** Pedro Galera  
> **Tecnologías:** ESP32 (C++) · Apache Airflow · PySpark · HDFS · MinIO (S3A) · Apache Superset · Python

Pipeline de Big Data de extremo a extremo para el procesamiento de telemetría IoT siguiendo la **Arquitectura Medallón** (Bronze → Silver → Gold). Los datos son recogidos por un dispositivo **ESP32** que envía lecturas vía HTTP a Google Sheets; el CSV exportado de Sheets es la fuente de entrada al pipeline orquestado con Apache Airflow.

---

## 📋 Tabla de Contenidos

- [Descripción del Proyecto](#-descripción-del-proyecto)
- [Arquitectura Completa](#-arquitectura-completa)
- [Estructura del Repositorio](#-estructura-del-repositorio)
- [Flujo del Pipeline (DAG)](#-flujo-del-pipeline-dag)
- [Descripción de los Archivos](#-descripción-de-los-archivos)
- [Tecnologías y Dependencias](#-tecnologías-y-dependencias)
- [Configuración de Calidad de Datos](#-configuración-de-calidad-de-datos)
- [Cómo Ejecutar](#-cómo-ejecutar)
- [Dashboard en Superset](#-dashboard-en-superset)

---

## 🎯 Descripción del Proyecto

El proyecto implementa un pipeline completo de Big Data para sensores IoT de entornos de aula. El sistema tiene **dos grandes bloques**:

1. **Capa de adquisición física:** Un microcontrolador **ESP32** equipado con sensor DHT11 (temperatura y humedad) y un LDR (luz/oscuridad) envía sus lecturas cada 10 segundos mediante peticiones **HTTP GET** a un endpoint de **Google Sheets**. Este actúa como receptor gratuito y exportable, acumulando los registros en un fichero **CSV** que se proporciona manualmente al sistema como `telemetria.csv`.

2. **Capa de procesamiento (pipeline Airflow):** El CSV es procesado por un DAG de Apache Airflow de 6 tareas que introduce anomalías controladas para test, valida la calidad de los datos, los transforma mediante PySpark en capas Bronze → Silver → Gold almacenadas en HDFS y MinIO, y finalmente aprovisiona un dashboard analítico en Apache Superset.

### Características principales

- ✅ **Dispositivo IoT real (ESP32)** con sensor DHT11 y LDR, pantalla OLED SSD1306
- ✅ **Ingesta vía HTTP** a Google Sheets como receptor de bajo coste
- ✅ **Inyección controlada de anomalías** para validar la robustez del pipeline
- ✅ **Control de calidad multi-regla** (rangos válidos, nulos, duplicados, fechas corruptas)
- ✅ **Cuarentena de registros inválidos** con reporte de auditoría en HDFS
- ✅ **Transformaciones Spark** tipadas y particionadas por fecha
- ✅ **Agregaciones horarias** para métricas Gold listas para consumo analítico
- ✅ **Aprovisionamiento automático** de 6 gráficas y un dashboard en Superset vía REST API
- ✅ **Orquestación completa** con Apache Airflow (DAG secuencial de 6 tareas)

---

## 🏗️ Arquitectura Completa

```
 ┌─────────────────────────────────────────────────────────────────┐
 │                  CAPA DE ADQUISICIÓN (Hardware)                 │
 │                                                                 │
 │  [DHT11 + LDR]  ──►  [ESP32 C++]  ──► HTTP GET ──► [Google   │
 │   Temp/Hum/Luz          Cada 10s              Sheets (CSV)]    │
 └─────────────────────────────────┬───────────────────────────────┘
                                   │  Exportación manual del CSV
                                   ▼
 ┌─────────────────────────────────────────────────────────────────┐
 │              CAPA DE PROCESAMIENTO (Apache Airflow)             │
 │                                                                 │
 │  telemetria.csv                                                 │
 │       │                                                         │
 │       ▼                                                         │
 │  [T1] generate_iot_data  ──►  iot_raw_data.jsonl (con errores) │
 │       │                                                         │
 │       ▼                                                         │
 │  [T2] load_bronze_hdfs   ──►  HDFS /datalake/bronze/           │
 │       │                                                         │
 │       ▼                                                         │
 │  [T3] validate_raw       ──►  HDFS /datalake/quarantine/       │
 │       │                       HDFS /datalake/audit/            │
 │       ▼                                                         │
 │  [T4] bronze_to_silver   ──►  MinIO s3a://datalake/silver/     │
 │       │                       (Parquet particionado por fecha)  │
 │       ▼                                                         │
 │  [T5] silver_to_gold     ──►  MinIO s3a://datalake/gold/       │
 │       │                       (Métricas horarias agregadas)     │
 │       ▼                                                         │
 │  [T6] provision_superset ──►  Dashboard "IoT Aula 01"          │
 └─────────────────────────────────────────────────────────────────┘
```

---

## 📁 Estructura del Repositorio

```
DAG_pedro_galera_fernandez/
│
├── README.md                              # Este archivo
│
└── DAG/
    ├── .airflowignore                     # Exclusiones de Airflow
    ├── codigo_esp32.cpp                   # Firmware del dispositivo IoT (ESP32)
    ├── iot_medallion_pipeline.py          # Definición principal del DAG
    │
    └── jobs/                             # Scripts de cada tarea del pipeline
        ├── generate_iot_data.py          # T1: Lee CSV e inyecta anomalías controladas
        ├── load_bronze_hdfs.py           # T2: Carga datos en capa Bronze (HDFS)
        ├── validate_raw.py               # T3: Validación y control de calidad
        ├── bronze_to_silver.py           # T4: Transformación Bronze → Silver (Spark)
        ├── silver_to_gold.py             # T5: Agregación Silver → Gold (Spark)
        ├── provision_superset_dashboard.py  # T6: Aprovisiona dashboard Superset
        │
        ├── data/
        │   └── telemetria.csv            # Dataset IoT exportado de Google Sheets (~7 MB)
        │
        └── quality/
            └── rules_iot.yaml            # Reglas de calidad configurables
```

---

## 🔄 Flujo del Pipeline (DAG)

El DAG `iot_medallion_pipeline` define una cadena secuencial de 6 tareas:

```
generate_iot_data >> load_bronze_hdfs >> validate_raw >> bronze_to_silver >> silver_to_gold >> provision_superset_dashboard
```

| Orden | Task ID | Script | Descripción |
|:---:|---|---|---|
| 1 | `generate_iot_data` | `generate_iot_data.py` | Lee `telemetria.csv` e inyecta errores controlados; genera `.jsonl` en bruto |
| 2 | `load_bronze_hdfs` | `load_bronze_hdfs.py` | Sube el `.jsonl` a HDFS bajo la ruta Bronze con partición por fecha |
| 3 | `validate_raw` | `validate_raw.py` | Aplica reglas de calidad YAML, separa válidos/cuarentena y genera reporte JSON |
| 4 | `bronze_to_silver` | `bronze_to_silver.py` | Job Spark: tipado y escritura Parquet particionada en MinIO (Silver) |
| 5 | `silver_to_gold` | `silver_to_gold.py` | Job Spark: agregaciones horarias en MinIO (Gold) |
| 6 | `provision_superset_dashboard` | `provision_superset_dashboard.py` | Crea/actualiza 6 gráficas y el dashboard en Superset vía REST API |

---

## 📄 Descripción de los Archivos

### `DAG/codigo_esp32.cpp` — Firmware del Dispositivo IoT

Código en **C++** (Arduino/ESP-IDF) para el microcontrolador **ESP32**. Implementa la capa de adquisición física del sistema:

**Hardware conectado:**

| Componente | Pin | Función |
|---|---|---|
| Sensor DHT11 | GPIO 4 | Temperatura y humedad relativa |
| LDR (fotorresistencia) | GPIO 5 | Detección de luz/oscuridad |
| Pantalla OLED SSD1306 | I2C (SDA/SCL) | Visualización local de datos |

**Lógica del firmware:**

1. **Conexión Wi-Fi** — Se conecta a la red configurada con las credenciales `ssid`/`password`.
2. **Lectura de sensores** — Cada 10 segundos lee temperatura, humedad, estado de luz y calcula el uptime.
3. **Visualización OLED** — Muestra en pantalla el ID del dispositivo (MAC), temperatura, humedad y estado de luz en tiempo real.
4. **Envío HTTP GET** — Construye una URL con todos los parámetros como query string y la envía al endpoint de Google Sheets:

```
GET https://<serverName>?idEvento=N&idDevice=XX:XX:XX&temp=22.5&hum=60.0&luz=Luz&voltaje=3.3&uptime=T&tConex=ms
```

5. **Registro de respuesta** — Muestra en pantalla y por Serial el código de respuesta HTTP de cada envío.

Los datos se acumulan automáticamente en **Google Sheets**, que actúa como receptor persistente. Cuando se desea procesar un lote, se exporta la hoja como `telemetria.csv`.

---

### `DAG/iot_medallion_pipeline.py`

Definición principal del DAG de Airflow. Configura:
- `owner`: Pedro Galera
- `retries`: 1, con delay de 2 minutos
- `schedule_interval`: `None` (ejecución manual o bajo demanda)
- Prefijo de entorno Spark (`SPARK_CMD_PREFIX`) con instalación de PySpark y drivers Hadoop-AWS

---

### `DAG/jobs/generate_iot_data.py`

Lee el archivo `telemetria.csv` (exportado de Google Sheets) e **introduce errores controlados y reproducibles** (semilla numpy `42`) para simular condiciones reales de fallo en sensores IoT:

| Tipo de Anomalía | Porcentaje afectado | Descripción |
|---|---|---|
| Temperatura fuera de rango | 0.5% | Valores: 150°C, -99°C, 200°C |
| Humedad imposible | 0.5% | Valores: -15%, 130%, 105.5% |
| Timestamp nulo | 0.3% | Campo timestamp → NaN |
| Fecha con error físico | 0.3% | Formato "2026-99-99 25:61:00" |
| Voltaje inválido | 0.4% | Valores: -5.0V, 120V |
| Duplicados exactos | 1.0% | Clona registros al final del dataset |

Genera el fichero de salida en formato **JSON Lines** (`/tmp/iot_raw_data.jsonl`).

---

### `DAG/jobs/load_bronze_hdfs.py`

Conecta al namenode HDFS vía **WebHDFS** (`http://namenode:9870`) y sube el fichero `.jsonl` a la ruta Bronze con partición automática por fecha:

```
/datalake/bronze/iot/sensor_aula_01/year=YYYY/month=MM/day=DD/sensor_data_raw.jsonl
```

---

### `DAG/jobs/validate_raw.py`

Motor de **control de calidad multi-regla** con las siguientes fases:

1. **Carga dinámica de reglas** desde `quality/rules_iot.yaml`
2. **Descarga de datos** desde HDFS Bronze
3. **Evaluación por registro** con detección de:
   - Timestamps nulos o corruptos: `NULOS_EN_CAMPOS_CRITICOS`, `FECHA_INCOHERENTE`
   - Duplicados por hash SHA-256 determinista: `EVENTO_DUPLICADO`
   - Métricas fuera de rango: `TEMP_FUERA_DE_RANGO`, `HUMEDAD_FUERA_DE_RANGO`, `VOLTAJE_FUERA_DE_RANGO`
4. **Cuarentena** de registros inválidos en HDFS (`/datalake/quarantine/`)
5. **Reporte de auditoría** JSON almacenado en HDFS (`/datalake/audit/`) e inyectado en los logs de Airflow

Genera el fichero limpio (`/tmp/iot_clean_data.jsonl`) para las tareas Spark posteriores.

---

### `DAG/jobs/bronze_to_silver.py`

Job **PySpark** que transforma los datos limpios en una capa Silver estructurada:

- **Entrada:** `/tmp/iot_clean_data.jsonl` (local)
- **Salida:** `s3a://datalake/silver/iot/sensor_aula_01/` (MinIO, formato Parquet)
- **Operaciones:**
  - Tipado explícito de todas las columnas
  - Parseo de timestamps con formato `d/M/yyyy H:mm:ss`
  - Extracción de columnas de partición: `year`, `month`, `day`, `hour`
  - Filtrado de registros con timestamp no parseable
  - Escritura Parquet particionada por `year/month/day`

---

### `DAG/jobs/silver_to_gold.py`

Job **PySpark** que agrega los datos Silver para crear la capa Gold analítica:

- **Entrada:** `s3a://datalake/silver/iot/sensor_aula_01/` (MinIO, Parquet)
- **Salida:** `s3a://datalake/gold/iot/sensor_aula_01/hourly_metrics/` (MinIO, Parquet)
- **Agregaciones por hora y dispositivo:**

| Métrica Gold | Función | Descripción |
|---|---|---|
| `avg_temperature` | AVG | Temperatura media horaria |
| `max_temperature` | MAX | Temperatura máxima horaria |
| `min_temperature` | MIN | Temperatura mínima horaria |
| `avg_humidity` | AVG | Humedad relativa media horaria |
| `avg_voltage` | AVG | Voltaje de batería medio horario |
| `avg_latency` | AVG | Latencia de red media horaria |
| `num_events` | COUNT | Número de eventos por hora |
| `lecturas_luz` | SUM | Lecturas con condición de luz |
| `lecturas_oscuro` | SUM | Lecturas con condición de oscuridad |

---

### `DAG/jobs/provision_superset_dashboard.py`

Script de **aprovisionamiento automático** del cuadro de mando en Apache Superset vía REST API:

1. Autenticación JWT y obtención de token CSRF
2. Creación idempotente de **6 gráficas**:

| Nº | Nombre | Tipo | Agregación |
|:---:|---|---|---|
| 1 | Temperatura por Día (Avg/Max/Min) | Line Chart | Diaria |
| 2 | Ratio Luz vs Oscuridad por Día | Area Chart | Diaria |
| 3 | Total Registros Recibidos (KPI) | Big Number | Total |
| 4 | Latencia Promedio de Red (KPI) | Big Number | Total |
| 5 | Humedad Promedio vs Umbral de Confort | Line Chart | Diaria |
| 6 | Número de Eventos por Día | Bar Chart | Diaria |

3. Creación o actualización del dashboard **"Cuadro de Mando Avanzado IoT - Aula 01"**
4. Vinculación de las 6 gráficas al dashboard

---

### `DAG/jobs/quality/rules_iot.yaml`

Fichero de **configuración declarativa** de las reglas de calidad (editable sin tocar código):

```yaml
id_dispositivo: "sensor_aula_01"

rangos_validos:
  temperatura:
    min: -10.0
    max: 50.0
  humedad:
    min: 0.0
    max: 100.0
  voltaje:
    min: 0.0
    max: 5.0

patrones_corruptos:
  fecha_error_fisico: "99-99"
```

---

### `DAG/jobs/data/telemetria.csv`

Dataset fuente de telemetría IoT (~7 MB), exportado de Google Sheets. Contiene las lecturas acumuladas del sensor ESP32 con los campos:
`timestamp`, `temp`, `hum`, `volt`, `lux`, `latency`, `uptime`, `id_dispositivo`, `id_evento`.

---

### `DAG/.airflowignore`

Excluye del escáner de Airflow los checkpoints de Jupyter (`.ipynb_checkpoints/` y `.*-checkpoint.py`).

---

## 🛠️ Tecnologías y Dependencias

| Tecnología | Versión / Notas | Rol en el Pipeline |
|---|---|---|
| ESP32 + Arduino C++ | DHT11, LDR, SSD1306 | Adquisición física de datos IoT |
| Google Sheets | Receptor HTTP gratuito | Almacenamiento intermedio de lecturas |
| Apache Airflow | >= 2.x | Orquestador del DAG |
| Python | 3.8+ | Lenguaje base del pipeline |
| PySpark | Instalado al vuelo | Transformaciones Bronze→Silver→Gold |
| Apache Hadoop HDFS | hadoop-aws 3.3.4 | Almacenamiento Bronze, Cuarentena, Auditoría |
| MinIO | S3-compatible | Almacenamiento Silver y Gold (Parquet) |
| Apache Superset | REST API v1 | Visualización del Dashboard |
| pandas | — | Lectura del CSV y manipulación de datos |
| numpy | — | Inyección reproducible de anomalías |
| hdfs (Python) | InsecureClient | Conexión a HDFS vía WebHDFS |
| PyYAML | Auto-instalado | Lectura de reglas de calidad |
| requests | Auto-instalado | Llamadas REST a Superset |

### Librerías Arduino para el ESP32

| Librería | Función |
|---|---|
| `Adafruit_GFX` + `Adafruit_SSD1306` | Pantalla OLED 128x64 |
| `DHT` (Adafruit) | Sensor de temperatura y humedad DHT11 |
| `WiFi` + `HTTPClient` + `WiFiClientSecure` | Conectividad Wi-Fi y envío HTTP/HTTPS |

### Servicios de Infraestructura (Docker Compose recomendado)

| Servicio | Host interno | Puerto |
|---|---|---|
| Airflow | — | 8080 |
| HDFS Namenode | `namenode` | 9870 (WebHDFS) |
| MinIO | `minio` | 9000 |
| Apache Superset | `superset` | 8088 |

---

## ⚙️ Configuración de Calidad de Datos

Las reglas de validación son **completamente configurables** editando el fichero `DAG/jobs/quality/rules_iot.yaml` sin necesidad de modificar código Python:

- **`rangos_validos`**: Límites mínimos y máximos aceptados para temperatura, humedad y voltaje.
- **`patrones_corruptos.fecha_error_fisico`**: Subcadena que identifica fechas físicamente imposibles (por defecto `"99-99"`).
- **`id_dispositivo`**: Identificador del sensor para los reportes de auditoría.

---

## 🚀 Cómo Ejecutar

### 1. Configurar el ESP32

1. Abrir `DAG/codigo_esp32.cpp` con el IDE de Arduino o PlatformIO
2. Rellenar las credenciales Wi-Fi (`ssid`, `password`) y la URL del Google Sheets (`serverName`)
3. Instalar las librerías necesarias: Adafruit SSD1306, DHT sensor library, WiFiClientSecure
4. Flashear el firmware en el ESP32

Una vez encendido, el dispositivo enviará una lectura cada 10 segundos a Google Sheets.

### 2. Obtener el CSV

1. Abrir el Google Sheets receptor
2. Exportar como CSV (Archivo > Descargar > CSV)
3. Renombrar el archivo a `telemetria.csv` y colocarlo en `DAG/jobs/data/`

### 3. Pre-requisitos del pipeline

- Docker y Docker Compose instalados
- Servicios levantados: Airflow, HDFS (Namenode + Datanode), MinIO y Superset
- El fichero `telemetria.csv` accesible en `/opt/airflow/dags/jobs/data/` dentro del contenedor de Airflow

### 4. Desplegar el DAG

Copiar la carpeta `DAG/` en la carpeta `dags/` de tu instancia de Airflow:

```bash
cp -r DAG/ /path/to/airflow/dags/
```

### 5. Activar y ejecutar el DAG

En la interfaz web de Airflow (`http://localhost:8080`):
1. Buscar el DAG `iot_medallion_pipeline`
2. Activarlo (toggle ON)
3. Dispararlo manualmente con **Trigger DAG**

### 6. Monitorizar la ejecución

Seguir el progreso en la Graph View de Airflow. Los logs de la tarea `validate_raw` incluirán el reporte de calidad completo.

---

## 📊 Dashboard en Superset

Una vez completado el pipeline, el dashboard **"Cuadro de Mando Avanzado IoT - Aula 01"** estará disponible en:

```
http://superset:8088/superset/dashboard/iot-analytics-gold-aula01/
```

Incluye las siguientes visualizaciones con agregación **diaria**:

| Gráfica | Tipo | Insight |
|---|---|---|
| Temperatura por Día (Avg/Max/Min) | Líneas | Evolución térmica del aula |
| Ratio Luz vs Oscuridad | Área apilada | Patrón de ocupación e iluminación |
| Total Registros Recibidos | KPI Big Number | Volumen total de lecturas |
| Latencia Promedio de Red | KPI Big Number | Calidad de conectividad del sensor |
| Humedad Promedio vs Umbral | Líneas | Confort ambiental (umbral: 70%) |
| Número de Eventos por Día | Barras | Frecuencia de telemetría diaria |

---

## 📝 Notas Adicionales

- El DAG está configurado con `schedule_interval=None`, debe lanzarse manualmente o integrarse en un trigger externo.
- Las credenciales de MinIO (`admin/adminadmin`) y Superset (`admin/admin`) son de desarrollo.
- Los jobs Spark se ejecutan en modo `local[1]` con 512 MB de memoria para compatibilidad con Docker con recursos reducidos. Ajustar para entornos productivos.
- El hash SHA-256 determinista usado en la deduplicación combina `id_dispositivo + timestamp + uptime`, garantizando idempotencia incluso si el DAG se re-ejecuta.
- Las credenciales Wi-Fi del ESP32 (`ssid`, `password`, `serverName`) están vacías en el repositorio por seguridad. Rellenarlas localmente antes de flashear.

---

*Pipeline desarrollado por **Pedro Galera** como proyecto de Big Data IoT con Arquitectura Medallón.*
