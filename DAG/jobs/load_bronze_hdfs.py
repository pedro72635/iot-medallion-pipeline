import datetime
import os
from hdfs import InsecureClient

def cargar_a_bronze_hdfs(local_file_path):
    # 1. Definimos la partición basada en la fecha
    hoy = datetime.datetime.now()
    year = "2026"
    month = f"{hoy.month:02d}"
    day = f"{hoy.day:02d}"
    
    hdfs_dir = f"/datalake/bronze/iot/sensor_aula_01/year={year}/month={month}/day={day}/"
    hdfs_file_path = os.path.join(hdfs_dir, "sensor_data_raw.jsonl")
    
    print("[*] Conectando a HDFS vía WebHDFS...")
    # 2. Nos conectamos al contenedor 'namenode' por el puerto 9870
    # Al pasar user='root', Hadoop nos dará permiso total para escribir
    client = InsecureClient('http://namenode:9870', user='root')
    
    print(f"[*] Creando estructura de directorios en HDFS: {hdfs_dir}")
    # Esto reemplaza al 'hdfs dfs -mkdir -p'
    client.makedirs(hdfs_dir)
    
    print(f"[*] Transfiriendo archivo en bruto a la Capa Bronze en HDFS...")
    # Esto reemplaza al 'hdfs dfs -put -f'
    client.upload(hdfs_file_path, local_file_path, overwrite=True)
    
    print(f"[✓] Éxito. Datos almacenados en Capa Bronze de HDFS: {hdfs_file_path}")

if __name__ == "__main__":
    # Asegúrate de que esta ruta coincida exactamente con la que generó 
    # la tarea anterior (generate_iot_data.py)
    LOCAL_RAW_PATH = "/tmp/iot_raw_data.jsonl" 
    
    cargar_a_bronze_hdfs(LOCAL_RAW_PATH)