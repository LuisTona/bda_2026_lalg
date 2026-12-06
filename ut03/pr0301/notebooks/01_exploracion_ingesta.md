```python
S3_BUCKET_NAME="datalake-turismo-bronce-laag"
AEMET_API_KEY="eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJsdWlzYWxiZXJ0b2FnMjFAZ21haWwuY29tIiwianRpIjoiNzczNDk2NTctMTc3YS00ZGUxLThhZGQtNzYwODZiNTNiZTlmIiwiZXhwIjoxODA0MTUwOTA4LCJpc3MiOiJBRU1FVCIsImlhdCI6MTc5NTUxMDkwOCwidXNlcklkIjoiNzczNDk2NTctMTc3YS00ZGUxLThhZGQtNzYwODZiNTNiZTlmIiwicm9sZSI6IiJ9.rgR2jH8oR_x-7TsHnwsfxS09G_r5mWuqx0wPruLKmdU"
```


```python
from pathlib import Path
import requests
import pandas as pd
import json
import time
import requests

url_csv = "https://vgonzalez165.github.io/apuntes_bda/practicas/ut03/data/playas.csv"
ruta_destino = Path("./data/playas.csv")

# Crea la carpeta ./data si no existe
ruta_destino.parent.mkdir(parents=True, exist_ok=True)

response = requests.get(url_csv, timeout=15)
response.raise_for_status()  # Lanza una excepción si hay error HTTP (404, 500...)

# Guardamos el contenido binario directamente en disco
with open(ruta_destino, "wb") as f:
    f.write(response.content)

# Lectura del catálogo MITECO (separado por comas, UTF-8)
df_miteco = pd.read_csv("./data/playas.csv", sep=",", encoding="utf-8", dtype={"Código_IN": str})
# Aseguramos que el código INE tenga siempre 5 dígitos rellenando con ceros a la izquierda
df_miteco["Código_IN"] = df_miteco["Código_IN"].str.zfill(5)


id_playa = "0301101"
url_endpoint = f"https://opendata.aemet.es/opendata/api/prediccion/especifica/playa/{id_playa}"
headers = {"api_key": AEMET_API_KEY, "Accept": "application/json"}

# PASO 1: Petición inicial para obtener la URL de los datos
resp_control = requests.get(url_endpoint, headers=headers, timeout=10)
resp_control.raise_for_status()
info_control = resp_control.json()

# Verificamos el estado interno que devuelve AEMET (200 = éxito, 404 = playa sin datos)
if info_control.get("estado") == 200:
    url_datos_finales = info_control["datos"]

    # PASO 2: Descarga de los datos reales desde la URL temporal
    resp_datos = requests.get(url_datos_finales, timeout=10)
    resp_datos.raise_for_status()

    # Forzamos la codificación correcta antes de parsear el JSON para conservar tildes y eñes
    resp_datos.encoding = "ISO-8859-15"
    datos_prediccion = resp_datos.json()

    # OPCIÓN A: Guardar en un fichero local
    with open(f"./data/pred_{id_playa}.json", "w", encoding="utf-8") as f:
        json.dump(datos_prediccion, f, ensure_ascii=False, indent=2)

# Pausa para no saturar la cuota de la API (evita error HTTP 429)
time.sleep(1.5)
```


```python

from datetime import datetime, timezone
import json
import boto3

s3_client = boto3.client("s3")

# Generamos marca de tiempo actual en UTC (ISO 8601) y variables de particionado
ahora = datetime.now(timezone.utc)
timestamp_iso = ahora.strftime("%Y-%m-%dT%H:%M:%SZ")
ruta_particion = f"year={ahora.year}/month={ahora.month:02d}/day={ahora.day:02d}"

# -------------------------------------------------------------------------
# CASO A: Subir un fichero que ya existe en tu disco local (upload_file)
# -------------------------------------------------------------------------
s3_client.upload_file(
    Filename="./data/playas.csv",
    Bucket=S3_BUCKET_NAME,
    Key="bronce/catalogos/miteco_playas/v1/playas.csv",
    ExtraArgs={"Metadata": {"source": "MITECO_OpenData", "ingestion_timestamp": timestamp_iso}},
)

# -------------------------------------------------------------------------
# CASO B: Subir un JSON directamente desde una variable en RAM (put_object)
# -------------------------------------------------------------------------
# Convertimos la lista/diccionario de Python a texto JSON en UTF-8 (bytes)
json_en_bytes = json.dumps(datos_prediccion, ensure_ascii=False, indent=2).encode("utf-8")
s3_key_json = f"bronce/meteorologia/aemet_prediccion_playas/{ruta_particion}/pred_playa_{id_playa}_{ahora.strftime('%H%M%S')}.json"

s3_client.put_object(
    Bucket=S3_BUCKET_NAME,
    Key=s3_key_json,
    Body=json_en_bytes,
    ContentType="application/json",
    Metadata={"source": "AEMET_API", "ingestion_timestamp": timestamp_iso},
)
```




    {'ResponseMetadata': {'RequestId': 'BF4H22VFE0V0BKWW',
      'HostId': 'SoghVOH2KG0tfrSzMj2LYOPHrPd74Eu1g/HBRyZNl9GzLPHm2PqEY3VK/1LBi8gQqJIlzoJt1k5wl2vBzc6DY+SeNDhGR8Kt',
      'HTTPStatusCode': 200,
      'HTTPHeaders': {'x-amz-id-2': 'SoghVOH2KG0tfrSzMj2LYOPHrPd74Eu1g/HBRyZNl9GzLPHm2PqEY3VK/1LBi8gQqJIlzoJt1k5wl2vBzc6DY+SeNDhGR8Kt',
       'x-amz-request-id': 'BF4H22VFE0V0BKWW',
       'server': 'AmazonS3',
       'date': 'Wed, 02 Dec 2026 08:53:24 GMT',
       'x-amz-server-side-encryption': 'AES256',
       'etag': '"58ed34d57b2cb05b970e502929155a72"',
       'x-amz-checksum-crc32': 'Cyo+gQ==',
       'x-amz-checksum-type': 'FULL_OBJECT',
       'content-length': '0'},
      'RetryAttempts': 0},
     'ETag': '"58ed34d57b2cb05b970e502929155a72"',
     'ChecksumCRC32': 'Cyo+gQ==',
     'ChecksumType': 'FULL_OBJECT',
     'ServerSideEncryption': 'AES256'}


**:arrow_left: [Volver atras](../pr0301.md)**