import requests
import json
import logging
import sys

# Configuración de logs limpia y estándar
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger("superset_provisioner")

def provision_superset_charts_and_dashboard():
    SUPERSET_URL = "http://superset:8088"
    USERNAME = "admin"
    PASSWORD = "admin"
    DATASET_ID = 4  # ID de la tabla Gold en Superset
    
    # Paleta de colores unificada para todo el Dashboard
    PALETA_COLORES = "supersetColors"

    logger.info("====================================================")
    logger.info("CUADRO DE MANDO REALIZADO:")
    logger.info(f"Target URL: {SUPERSET_URL} | Dataset ID: {DATASET_ID}")
    logger.info("====================================================")

    session = requests.Session()

    # ---- PASO 1: AUTENTICACIÓN ----
    logger.info(f"[*] Paso 1: Intentando autenticar al usuario '{USERNAME}'...")
    try:
        login_resp = session.post(f"{SUPERSET_URL}/api/v1/security/login", json={
            "username": USERNAME,
            "password": PASSWORD,
            "provider": "db"
        }, timeout=10)
        
        login_resp.raise_for_status()
        jwt_token = login_resp.json().get("access_token")
        
        session.headers.update({
            "Authorization": f"Bearer {jwt_token}",
            "Content-Type": "application/json"
        })
        logger.info("[✓] JWT Token obtenido correctamente.")
    except Exception as e:
        logger.error(f"[X] Error en el proceso de Login: {str(e)}")
        sys.exit(1)

    # ---- PASO 2: OBTENER TOKEN CSRF ----
    logger.info("[*] Paso 2: Solicitando token de seguridad CSRF...")
    try:
        csrf_resp = session.get(f"{SUPERSET_URL}/api/v1/security/csrf_token/", timeout=10)
        csrf_token = csrf_resp.json().get("result")
        session.headers.update({"X-CSRFToken": csrf_token})
        logger.info("[✓] Token CSRF inyectado en las cabeceras.")
    except Exception as e:
        logger.warning(f"[!] No se pudo obtener token CSRF explícito: {str(e)}. Continuando...")

    # ---- PASO 3: CONFIGURACIÓN DE LAS 6 GRÁFICAS MODIFICADAS ----
    logger.info("[*] Paso 3: Procesando especificaciones de las 6 gráficas adaptadas a días...")
    
    charts_spec = [
        # 1. Temperatura media por DÍA con máximos y mínimos
        ("Temperatura por Día (Avg/Max/Min)", "echarts_timeseries_line", {
            "metrics": [
                {"expressionType": "SIMPLE", "column": {"column_name": "avg_temperature"}, "aggregate": "AVG", "label": "Temp Media Diaria"},
                {"expressionType": "SIMPLE", "column": {"column_name": "max_temperature"}, "aggregate": "MAX", "label": "Temp Max Diaria"},
                {"expressionType": "SIMPLE", "column": {"column_name": "min_temperature"}, "aggregate": "MIN", "label": "Temp Min Diaria"}
            ],
            "granularity_sqla": "date_hour", # Columna temporal base
            "time_grain_sqla": "P1D",       # Forzar agregación temporal a 1 Día (Daily)
            "time_range": "No filter",
            "color_scheme": PALETA_COLORES
        }),
        
        # 2. Porcentaje de luz y oscuridad acumulado por DÍA
        ("Ratio Luz vs Oscuridad por Día", "echarts_area", {
            "metrics": [
                {"expressionType": "SIMPLE", "column": {"column_name": "lecturas_luz"}, "aggregate": "SUM", "label": "Luz"},
                {"expressionType": "SIMPLE", "column": {"column_name": "lecturas_oscuro"}, "aggregate": "SUM", "label": "Oscuridad"}
            ],
            "granularity_sqla": "date_hour",
            "time_grain_sqla": "P1D",       # Agregación por día
            "time_range": "No filter", 
            "contributionMode": "row",
            "color_scheme": PALETA_COLORES
        }),
        
        # 3. Indicador KPI Total registros recibidos con texto personalizado
        ("Total Registros Recibidos (KPI)", "big_number_total", {
            "metric": {"expressionType": "SIMPLE", "column": {"column_name": "num_events"}, "aggregate": "SUM", "label": "Registros Recibidos"},
            "subheader": "Total de lecturas IoT procesadas en el nodo",
            "color_scheme": PALETA_COLORES
        }),
        
        # 4. NUEVO INTERESANTE: Indicador KPI con el promedio de latencia de red (Sustituye % válidos)
        ("Latencia Promedio de Red (KPI)", "big_number_total", {
            "metric": {"expressionType": "SIMPLE", "column": {"column_name": "avg_latency"}, "aggregate": "AVG", "label": "Latencia Media (ms)"},
            "subheader": "Tiempo de respuesta del envío de sensores al Data Lake",
            "color_scheme": PALETA_COLORES
        }),
        
        # 5. NUEVO INTERESANTE: Humedad Promedio Diaria vs Umbral de Confort del Aula (Sustituye Voltaje)
        ("Humedad Promedio vs Umbral de Confort", "echarts_timeseries_line", {
            "metrics": [
                {"expressionType": "SIMPLE", "column": {"column_name": "avg_humidity"}, "aggregate": "AVG", "label": "Humedad Promedio Diaria"}
            ],
            "granularity_sqla": "date_hour",
            "time_grain_sqla": "P1D",       # Agregación por día
            "time_range": "No filter",
            "plots": [{"plotType": "line", "value": 70.0, "label": "Límite Humedad Confortable (70%)"}],
            "color_scheme": PALETA_COLORES
        }),
        
        # 6. Gráfico de barras con el número de eventos por DÍA
        ("Número de Eventos por Día", "echarts_timeseries_bar", {
            "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "num_events"}, "aggregate": "SUM", "label": "Eventos Totales"}],
            "granularity_sqla": "date_hour",
            "time_grain_sqla": "P1D",       # Cambiado de hora a día
            "time_range": "No filter",
            "color_scheme": PALETA_COLORES
        })
    ]

    errores = 0
    exitos = 0
    chart_ids = []

    for name, viz_type, params in charts_spec:
        chart_id = None
        try:
            search_url = f"{SUPERSET_URL}/api/v1/chart/?q=(filters:!((col:slice_name,opr:eq,value:'{name}')))"
            search_resp = session.get(search_url, timeout=10)
            
            if search_resp.status_code == 200:
                results = search_resp.json().get("result", [])
                if results:
                    chart_id = results[0].get("id")
                    logger.info(f"   [–] La gráfica '{name}' ya existe. Reutilizando ID: {chart_id}")
        except Exception as e:
            logger.warning(f"   [!] Error al verificar existencia de gráfica '{name}': {e}")

        if not chart_id:
            logger.info(f" ➡️ Creando nuevo componente: '{name}' ({viz_type})...")
            payload = {
                "slice_name": name,
                "viz_type": viz_type,
                "datasource_id": DATASET_ID,
                "datasource_type": "table",
                "params": json.dumps(params)
            }
            try:
                resp = session.post(f"{SUPERSET_URL}/api/v1/chart/", json=payload, timeout=10)
                if resp.status_code in [200, 201, 211]:
                    chart_id = resp.json().get("id")
                    logger.info(f"   [✓] Creado con éxito. ID: {chart_id}")
                    exitos += 1
                else:
                    logger.error(f"   [X] Error al crear '{name}'. Código: {resp.status_code} | Detalle: {resp.text}")
                    errores += 1
            except Exception as e:
                logger.error(f"   [X] Excepción en '{name}': {str(e)}")
                errores += 1
        else:
            exitos += 1

        if chart_id:
            chart_ids.append(chart_id)

    # ---- PASO 4: CREACIÓN Y ACTUALIZACIÓN DEL DASHBOARD ----
    if errores == 0 and len(chart_ids) > 0:
        DASHBOARD_TITLE = "Cuadro de Mando Avanzado IoT - Aula 01"
        dashboard_id = None
        
        try:
            search_dash_url = f"{SUPERSET_URL}/api/v1/dashboard/?q=(filters:!((col:dashboard_title,opr:eq,value:'{DASHBOARD_TITLE}')))"
            search_dash_resp = session.get(search_dash_url, timeout=10)
            if search_dash_resp.status_code == 200:
                dash_results = search_dash_resp.json().get("result", [])
                if dash_results:
                    dashboard_id = dash_results[0].get("id")
                    logger.info(f"   [–] El Dashboard '{DASHBOARD_TITLE}' ya existe. ID detectado: {dashboard_id}")
        except Exception as e:
            logger.warning(f"   [!] Error al verificar existencia del Dashboard: {e}")

        dashboard_payload = {
            "dashboard_title": DASHBOARD_TITLE,
            "slug": "iot-analytics-gold-aula01",
            "published": True
        }

        try:
            if dashboard_id:
                dash_resp = session.put(f"{SUPERSET_URL}/api/v1/dashboard/{dashboard_id}", json=dashboard_payload, timeout=10)
                accion = "actualizado"
            else:
                dashboard_payload["position_json"] = json.dumps({})
                dash_resp = session.post(f"{SUPERSET_URL}/api/v1/dashboard/", json=dashboard_payload, timeout=10)
                if dash_resp.status_code in [200, 201]:
                    dashboard_id = dash_resp.json().get("id")
                accion = "creado"

            if dash_resp.status_code in [200, 201]:
                logger.info(f"[✓] ÉXITO: Base del Dashboard '{DASHBOARD_TITLE}' {accion} de forma segura.")
                
                # Vinculación inversa de las 6 nuevas relaciones de forma limpia
                for cid in chart_ids:
                    session.put(f"{SUPERSET_URL}/api/v1/chart/{cid}", json={
                        "dashboards": [dashboard_id]
                    }, timeout=5)
                logger.info("[✓] Relaciones e IDs de las 6 gráficas diarias inyectadas en el Dashboard correctamente.")
            else:
                logger.error(f"[X] Falló la operación en el Dashboard. Código: {dash_resp.status_code} | Detalle: {dash_resp.text}")
                errores += 1
        except Exception as e:
            logger.error(f"[X] Excepción crítica al procesar el Dashboard: {str(e)}")
            errores += 1

    # ---- RESUMEN DE CONTROL ----
    logger.info("====================================================")
    logger.info("RESUMEN FINAL DE LA OPERACIÓN:")
    logger.info(f" Componentes procesados (Diarios unificados): {exitos} / 6")
    logger.info(f" Componentes con fallos: {errores}")
    logger.info("====================================================")
    
    if errores > 0:
        sys.exit(1)

if __name__ == "__main__":
    provision_superset_charts_and_dashboard()