# EJECUCIÓN DEL PIPELINE

## 1. Docker

Primero necesitamos preparar nuestro entorno con los servicios levantados. Para ello, levantaremos los perfiles de Docker necesarios (como `core`, `batch`, `orchestration` y `bi` según la arquitectura definida). 

Ejecuta el siguiente comando en la terminal, en el mismo directorio donde se encuentra tu archivo `docker-compose.yml`:

```bash
docker compose --profile core --profile batch --profile orchestration --profile bi up -d
```
*(Nota: Si también necesitas la monitorización, puedes añadir `--profile monitoring` al comando o simplemente usar un comando que levante todos los servicios si tu entorno lo requiere).*

## 2. Archivos y Estructura

Como se ha mencionado en la documentación, se utiliza el contenedor de Airflow como repositorio de los scripts necesarios. 

Debemos colocar el archivo `iot_medallion_pipeline.py` en la carpeta `dags` de Airflow (localmente mapeada en `./src/airflow/dags`) para que Airflow detecte automáticamente nuestro DAG. 

Dentro de esta misma carpeta, crearemos o pegaremos la carpeta `jobs`, donde dejaremos todos los scripts de los jobs, además de los ficheros de datos y calidad (quality) en sus respectivas carpetas.

El árbol de directorios debería tener una estructura similar a esta:

```text
src/airflow/dags/
├── iot_medallion_pipeline.py
└── jobs/
    ├── data/
    │   └── ... (archivos .csv, .json, etc.)
    ├── quality/
    │   └── ... (archivos de reglas de calidad)
    └── ... (scripts .py de procesamiento)
```

## 3. Configuración y Ajustes

Lo siguiente que haremos (especialmente si hemos usado otro entorno o modificado las configuraciones por defecto) será **ajustar las URLs, credenciales o datos de sesión** para que correspondan con los nuestros. 

Estos parámetros se encuentran dentro de los propios scripts (revisar los constructores de las clases o las zonas de ajustes de rutas). Asegúrate de que todas las conexiones hacia HDFS, MinIO, Postgres o Spark apunten a los lugares correctos.

## 4. Ejecución y Visualización

Una vez que hemos ajustado todo correctamente, los pasos finales son:

1. **Entrar en Apache Airflow:** Accede a la interfaz web de Airflow navegando a [http://localhost:8081](http://localhost:8081) en tu navegador.
2. **Revisar el DAG:** Si hemos realizado el procedimiento correctamente y la sintaxis es válida, deberíamos ver nuestro DAG `iot_medallion_pipeline` en la lista principal.
3. **Ejecutar:** Activa el DAG (quitando la pausa) y lánzalo manualmente. Podremos ver todos los pasos (tareas) ejecutándose y pasando a color verde una vez finalicen correctamente.
4. **Ver el resultado en Superset:** Una vez que el pipeline se ha ejecutado por completo y los datos procesados están listos, podemos acceder a Apache Superset en [http://localhost:8089](http://localhost:8089) para visualizar nuestro dashboard final con la información ya curada.
