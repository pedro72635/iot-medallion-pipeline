import pandas as pd
import numpy as np
import os
import json

def introducir_errores_controlados(input_path, output_path):
    print(f"[*] Leyendo datos originales de: {input_path}")
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"No se encontró el archivo {input_path} en la raíz del proyecto.")
        
    df = pd.read_csv(input_path)
    
    # Fijamos semilla para que el comportamiento sea reproducible
    np.random.seed(42)
    total_filas = len(df)
    
    print(f"[*] Inyectando errores en un porcentaje controlado sobre {total_filas} registros...")
    
    # 1. Valores fuera de rango en Temperatura (0.5% de los datos) -> Ej: 150°C, -99°C
    idx_temp = np.random.choice(df.index, size=int(total_filas * 0.005), replace=False)
    df.loc[idx_temp, 'temp'] = np.random.choice([150.0, -99.0, 200.0], size=len(idx_temp))
    
    # 2. Valores imposibles en Humedad (0.5% de los datos) -> Ej: -15%, 130%
    idx_hum = np.random.choice(df.index, size=int(total_filas * 0.005), replace=False)
    df.loc[idx_hum, 'hum'] = np.random.choice([-15.0, 130.0, 105.5], size=len(idx_hum))
    
    # 3. Campos Nulos en marcas temporales (0.3% de los datos)
    idx_null_ts = np.random.choice(df.index, size=int(total_filas * 0.003), replace=False)
    df.loc[idx_null_ts, 'timestamp'] = np.nan

    # 4. Fechas corruptas o con formato de error físico (0.3% de los datos)
    idx_date_corrupt = np.random.choice(df.index, size=int(total_filas * 0.003), replace=False)
    df.loc[idx_date_corrupt, 'timestamp'] = "2026-99-99 25:61:00"

    # 5. Voltaje de batería inválido (0.4% de los datos) -> Ej: -5.0V o 120V
    idx_volt = np.random.choice(df.index, size=int(total_filas * 0.004), replace=False)
    df.loc[idx_volt, 'volt'] = np.random.choice([-5.0, 120.0], size=len(idx_volt))
    
    # 6. Duplicados exactos (Clonamos un 1% de registros de forma aleatoria al final del set)
    idx_dup = np.random.choice(df.index, size=int(total_filas * 0.01), replace=False)
    df_duplicados = df.loc[idx_dup].copy()
    df = pd.concat([df, df_duplicados], ignore_index=True)
    
    # Guardar en formato JSON Lines
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w', encoding='utf-8') as f:
        for record in df.to_dict(orient='records'):
            # Convertir posibles NaNs nativos de pandas a cadenas legibles o None
            f.write(json.dumps(record, default=str) + '\n')
            
    print(f"[✓] Archivo de datos IoT con anomalías generado con éxito en: {OUTPUT_JSONL}")
    print(f"    Total de registros finales (con duplicados incluidos): {len(df)}")

if __name__ == "__main__":
    INPUT_CSV = "/opt/airflow/dags/jobs/data/telemetria.csv"
    OUTPUT_JSONL = "/tmp/iot_raw_data.jsonl"
    introducir_errores_controlados(INPUT_CSV, OUTPUT_JSONL)