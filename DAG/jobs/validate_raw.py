import json
import os
import datetime
import hashlib
import sys
from hdfs import InsecureClient

# Garantizar la presencia de PyYAML en el contenedor de Airflow
try:
    import yaml
except ImportError:
    import subprocess
    print("[*] PyYAML no detectado. Instalando dependencias al vuelo...")
    subprocess.check_call([sys.executable, "-m", "pip", "install", "PyYAML"])
    import yaml

def generar_uuid_hash(data):
    """Genera un hash único determinista para evitar duplicados por reinicios de contador"""
    dispositivo = str(data.get("id_dispositivo", "desconocido"))
    ts = str(data.get("timestamp", "sin_fecha"))
    uptime = str(data.get("uptime", "0"))
    # Concatenamos las variables para crear una huella digital única del evento
    string_base = f"{dispositivo}_{ts}_{uptime}"
    return hashlib.sha256(string_base.encode('utf-8')).hexdigest()

def ejecutar_control_calidad():
    # ---- 1. CARGA DINÁMICA DE REGLAS DESDE EL ARCHIVO YAML ----
    RUTA_REGLAS = "/opt/airflow/dags/jobs/quality/rules_iot.yaml"
    
    print(f"[*] Cargando reglas analíticas de calidad desde: {RUTA_REGLAS}")
    if not os.path.exists(RUTA_REGLAS):
        raise FileNotFoundError(f"No se encontró el fichero de reglas YAML en la ruta: {RUTA_REGLAS}")
        
    with open(RUTA_REGLAS, "r", encoding="utf-8") as f:
        config_reglas = yaml.safe_load(f)
        
    # Extracción de parámetros definidos en el archivo de configuración quality/rules_iot.yaml
    lim_temp = config_reglas["rangos_validos"]["temperatura"]
    lim_hum = config_reglas["rangos_validos"]["humedad"]
    lim_volt = config_reglas["rangos_validos"]["voltaje"]
    str_corrupto = config_reglas["patrones_corruptos"]["fecha_error_fisico"]
    device_name = config_reglas.get("id_dispositivo", "sensor_aula_01")

    # ---- 2. CONFIGURACIÓN DE ENTORNOS Y RUTAS DE DATOS ----
    hoy = datetime.datetime.now()
    year, month, day = "2026", f"{hoy.month:02d}", f"{hoy.day:02d}"
    
    bronze_dir = f"/datalake/bronze/iot/sensor_aula_01/year={year}/month={month}/day={day}/"
    quarantine_dir = f"/datalake/quarantine/iot/sensor_aula_01/year={year}/month={month}/day={day}/"
    audit_dir = f"/datalake/audit/iot/sensor_aula_01/year={year}/month={month}/day={day}/"
    
    hdfs_file_path = os.path.join(bronze_dir, "sensor_data_raw.jsonl")
    local_merged_raw = "/tmp/bronze_merged.jsonl"
    valid_clean_local_path = "/tmp/iot_clean_data.jsonl"
    local_quarantine = "/tmp/iot_quarantine.jsonl"
    report_path = "/tmp/quality_report.json"
    
    print("[*] Conectando a HDFS vía WebHDFS...")
    client = InsecureClient('http://namenode:9870', user='root')
    
    print(f"[*] Recuperando datos desde Bronze HDFS para validación de calidad: {hdfs_file_path}")
    try:
        client.download(hdfs_file_path, local_merged_raw, overwrite=True)
    except Exception as e:
        print(f"[!] Error descargando de HDFS: {e}")
        return
    
    total_records = 0
    valid_records = 0
    invalid_records = 0
    duplicates = 0
    null_timestamps = 0
    out_of_range_values = 0
    
    hashes_vistos = set()
    registros_validos = []
    registros_invalidos = []
    
    if not os.path.exists(local_merged_raw):
        print(f"[!] Error: El archivo temporal {local_merged_raw} no existe.")
        return

    # ---- 3. EVALUACIÓN DE REGISTROS ----
    with open(local_merged_raw, "r", encoding="utf-8") as f:
        for linea in f:
            linea = linea.strip()
            if not linea:
                continue
            total_records += 1
            
            try:
                data = json.loads(linea)
            except Exception:
                invalid_records += 1
                registros_invalidos.append({"error": "JSON_CORRUPTO", "raw_line": linea})
                continue
            
            id_unico_global = generar_uuid_hash(data)
            data["id_evento_global"] = id_unico_global
            
            ts = data.get("timestamp")
            try:
                temp = float(data.get("temp")) if data.get("temp") not in (None, 'nan', 'None') else None
                hum = float(data.get("hum")) if data.get("hum") not in (None, 'nan', 'None') else None
                volt = float(data.get("volt")) if data.get("volt") not in (None, 'nan', 'None') else None
            except ValueError:
                temp, hum, volt = None, None, None 
            
            es_valido = True
            errores_detectados = []
            
            # Validación: Campos Nulos en marcas temporales obligatorias
            if ts in (None, 'nan', ''):
                es_valido = False
                null_timestamps += 1
                errores_detectados.append("NULOS_EN_CAMPOS_CRITICOS")
                
            # Validación: Control de duplicados usando el hash único global
            if id_unico_global in hashes_vistos:
                es_valido = False
                duplicates += 1
                errores_detectados.append("EVENTO_DUPLICADO")
            else:
                if es_valido: 
                    hashes_vistos.add(id_unico_global)
            
            # Validación: Fechas corruptas o con formato de error físico
            if ts and str_corrupto in str(ts):
                es_valido = False
                errores_detectados.append("FECHA_INCOHERENTE")
                
            # Validación: Control de rangos válidos cargados desde rules_iot.yaml
            if temp is not None:
                if temp < lim_temp["min"] or temp > lim_temp["max"]:
                    es_valido = False
                    out_of_range_values += 1
                    errores_detectados.append("TEMP_FUERA_DE_RANGO")
            else:
                if "NULOS_EN_CAMPOS_CRITICOS" not in errores_detectados:
                    es_valido = False
                    errores_detectados.append("TEMP_NULA")
                    
            if hum is not None and (hum < lim_hum["min"] or hum > lim_hum["max"]):
                es_valido = False
                out_of_range_values += 1
                errores_detectados.append("HUMEDAD_FUERA_DE_RANGO")
                
            if volt is not None and (volt < lim_volt["min"] or volt > lim_volt["max"]):
                es_valido = False
                out_of_range_values += 1
                errores_detectados.append("VOLTAJE_FUERA_DE_RANGO")
                
            # Clasificación final
            if es_valido:
                valid_records += 1
                registros_validos.append(data)
            else:
                data["errors_log"] = errores_detectados
                registros_invalidos.append(data)
                invalid_records += 1
                
    # ---- 4. ESCRITURA Y CUARENTENA ----
    with open(valid_clean_local_path, "w", encoding="utf-8") as f:
        for r in registros_validos:
            f.write(json.dumps(r) + "\n")
            
    with open(local_quarantine, "w", encoding="utf-8") as f:
        for r in registros_invalidos:
            f.write(json.dumps(r) + "\n")
            
    print(f"[*] Subiendo datos en cuarentena a HDFS: {quarantine_dir}")
    client.makedirs(quarantine_dir)
    client.upload(os.path.join(quarantine_dir, "quarantine_data.jsonl"), local_quarantine, overwrite=True)
    
    # Generación automatizada del informe JSON final
    reporte_calidad = {
        "device_id": device_name,
        "execution_date": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "total_records": total_records,
        "valid_records": valid_records,
        "invalid_records": invalid_records,
        "duplicates_detected_by_hash": duplicates,
        "null_timestamps": null_timestamps,
        "out_of_range_metrics": out_of_range_values
    }
    
    # Guardar localmente en /tmp de forma intermedia
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(reporte_calidad, f, indent=4)
        
    # ---- 5. ALMACENAMIENTO DEL REPORTE EN HDFS ----
    print(f"[*] Subiendo reporte de calidad a HDFS: {audit_dir}")
    try:
        client.makedirs(audit_dir)
        client.upload(os.path.join(audit_dir, "quality_report.json"), report_path, overwrite=True)
        print("[✓] Reporte de calidad guardado exitosamente en HDFS.")
    except Exception as e:
        print(f"[!] Error al subir el reporte a HDFS: {e}")
        
    # ---- 6. INYECCIÓN DEL INFORME EN EL LOG DE AIRFLOW ----
    print("\n" + "="*60)
    print("[AUDITORÍA] CONTENIDO COMPLETO DEL INFORME DE CALIDAD:")
    print("="*60)
    print(json.dumps(reporte_calidad, indent=4))
    print("="*60 + "\n")
        
    print(f"[✓] Fase de calidad terminada con parámetros dinámicos YAML.")
    print(f"    Válidos: {valid_records} | En Cuarentena HDFS: {invalid_records}")

    return reporte_calidad

if __name__ == "__main__":
    ejecutar_control_calidad()