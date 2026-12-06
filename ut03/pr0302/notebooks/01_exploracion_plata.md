**:arrow_left: [Volver atras](../pr0302.md)**
```python
import io
import json
import boto3
import pandas as pd

bucket_name ="datalake-turismo-bronce-laag"
key_s3_object="bronce/meteorologia/aemet_prediccion_playas/year=2026/month=12/day=06/pred_playa_3301303_003156.json"

s3_client = boto3.client("s3")

# Leer un CSV desde S3 a Pandas
resp = s3_client.get_object(Bucket=bucket_name, Key="bronce/catalogos/miteco_playas/v1/playas.csv")
df_miteco = pd.read_csv(io.BytesIO(resp["Body"].read()), sep=",", encoding="utf-8", dtype={"Código_IN": str})

# Leer un JSON desde S3 a diccionario/lista Python
resp_json = s3_client.get_object(Bucket=bucket_name, Key=key_s3_object)
datos_json = json.loads(resp_json["Body"].read().decode("utf-8"))
```


```python
import numpy as np

# 1. Convertir celdas que solo tienen espacios (" ") en NaN real
df = df_miteco.replace(r"^\s*$", np.nan, regex=True)

# 2. Asegurar ceros a la izquierda en códigos INE
df["id_municipio"] = df["Código_IN"].astype(str).str.strip().str.zfill(5)

# 3. Convertir columnas "Sí"/"No" a booleanos reales
cols_bool = ["Duchas", "Aseos", "Acceso_dis", "Bandera_az"]
for col in cols_bool:
    df[col] = df[col].str.strip().str.lower().eq("sí")
```


```python
import re
import unicodedata
from difflib import SequenceMatcher

def normalizar_nombre(texto: str) -> str:
    if not isinstance(texto, str):
        return ""
    # Quitar tildes y pasar a minúsculas
    texto = unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode("utf-8").lower()
    # Quitar prefijos habituales de playas
    texto = re.sub(r"^(playa de la |playa del |playa de |playa |platja de |cala )", "", texto)
    # Dejar solo letras, números y un espacio simple
    texto = re.sub(r"[^a-z0-9\s]", " ", texto)
    return " ".join(texto.split())

def similitud(a: str, b: str) -> float:
    return SequenceMatcher(None, normalizar_nombre(a), normalizar_nombre(b)).ratio()

# Ejemplo de uso
score = similitud("Playa de El Postiguet", "El Postiguet")  # -> 1.0
print(score)
```

    1.0



```python
def aplanar_prediccion(datos_json: list, fecha_ingesta: str) -> list[dict]:
    filas = []
    if not datos_json:
        return filas
    
    playa = datos_json[0]
    id_playa = str(playa.get("id", "")).zfill(7)
    dias = playa.get("prediccion", {}).get("dia", [])

    for dia in dias:
        fecha_raw = str(dia.get("fecha", ""))  # Ej: "20261124"
        fecha_fmt = f"{fecha_raw[:4]}-{fecha_raw[4:6]}-{fecha_raw[6:8]}" if len(fecha_raw) == 8 else None

        filas.append({
            "id_playa": id_playa,
            "fecha_prediccion": fecha_fmt,
            "estado_cielo": dia.get("estadoCielo", {}).get("descripcion1"),
            "viento": dia.get("viento", {}).get("descripcion1"),
            "oleaje": dia.get("oleaje", {}).get("descripcion1"),
            "temp_maxima": dia.get("tMaxima", {}).get("valor1"),
            "temp_agua": dia.get("tAgua", {}).get("valor1"),
            "uv_max": dia.get("uvMax", {}).get("valor1"),
            "fecha_ingesta": fecha_ingesta
        })
    return filas
```


```python
import io
from datetime import datetime, timezone

def subir_parquet_a_s3(df: pd.DataFrame, bucket: str, key: str, s3_client) -> None:
    buffer = io.BytesIO()
    df.to_parquet(buffer, engine="pyarrow", compression="snappy", index=False)
    buffer.seek(0)  # Rebobinar el buffer al principio antes de subir

    timestamp_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=buffer.getvalue(),
        Metadata={"layer": "silver", "processed_timestamp": timestamp_iso},
    )
```


```python
# Este bloque lee todos los JSON que se subieron a S3 el 6 de diciembre 
# y junta sus predicciones en una tabla de pandas.
# En la ejecución leyó 30 JSON y obtuvo 120 filas.

prefijo_dia = key_s3_object.rsplit("/", 1)[0] + "/"
paginas = s3_client.get_paginator("list_objects_v2")

filas = []
num_json = 0

for pagina in paginas.paginate(Bucket=bucket_name, Prefix=prefijo_dia):
    for objeto in pagina.get("Contents", []):
        clave = objeto["Key"]
        if not clave.endswith(".json"):
            continue

        respuesta = s3_client.get_object(Bucket=bucket_name, Key=clave)
        datos = json.loads(respuesta["Body"].read().decode("utf-8"))
        fecha_ingesta = respuesta["Metadata"]["ingestion_timestamp"]

        filas.extend(aplanar_prediccion(datos, fecha_ingesta))
        num_json += 1

df_predicciones = pd.DataFrame(filas)
print(f"JSON leídos: {num_json} | Filas de predicción: {len(df_predicciones)}")
display(df_predicciones.head())
```

    JSON leídos: 30 | Filas de predicción: 120



<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>id_playa</th>
      <th>fecha_prediccion</th>
      <th>estado_cielo</th>
      <th>viento</th>
      <th>oleaje</th>
      <th>temp_maxima</th>
      <th>temp_agua</th>
      <th>uv_max</th>
      <th>fecha_ingesta</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>3301303</td>
      <td>2026-12-05</td>
      <td>nuboso</td>
      <td>flojo</td>
      <td>moderado</td>
      <td>16</td>
      <td>15</td>
      <td>1</td>
      <td>2026-12-06 00:31:56Z</td>
    </tr>
    <tr>
      <th>1</th>
      <td>3301303</td>
      <td>2026-12-06</td>
      <td>muy nuboso</td>
      <td>flojo</td>
      <td>fuerte</td>
      <td>14</td>
      <td>14</td>
      <td>1</td>
      <td>2026-12-06 00:31:56Z</td>
    </tr>
    <tr>
      <th>2</th>
      <td>3301303</td>
      <td>2026-12-07</td>
      <td>despejado</td>
      <td>flojo</td>
      <td>moderado</td>
      <td>13</td>
      <td>14</td>
      <td>1</td>
      <td>2026-12-06 00:31:56Z</td>
    </tr>
    <tr>
      <th>3</th>
      <td>3301303</td>
      <td>2026-12-08</td>
      <td>despejado</td>
      <td>flojo</td>
      <td>moderado</td>
      <td>13</td>
      <td>14</td>
      <td>1</td>
      <td>2026-12-06 00:31:56Z</td>
    </tr>
    <tr>
      <th>4</th>
      <td>3301303</td>
      <td>2026-12-05</td>
      <td>nuboso</td>
      <td>flojo</td>
      <td>moderado</td>
      <td>16</td>
      <td>15</td>
      <td>1</td>
      <td>2026-12-06 00:37:32Z</td>
    </tr>
  </tbody>
</table>
</div>



```python
# Eliminacion de los duplicados
columnas_clave = ["id_playa", "fecha_prediccion"]
filas_antes = len(df_predicciones)

predicciones_diarias = (
    df_predicciones
    .assign(instante_ingesta=pd.to_datetime(df_predicciones["fecha_ingesta"], utc=True))
    .sort_values("instante_ingesta")
    .drop_duplicates(subset=columnas_clave, keep="last")
    .drop(columns="instante_ingesta")
    .reset_index(drop=True)
)

# Mostramos los resultados de eliminar los duplicados
print(f"Filas antes: {filas_antes}")
print(f"Filas finales: {len(predicciones_diarias)}")
print(f"Duplicados eliminados: {filas_antes - len(predicciones_diarias)}")
display(predicciones_diarias[["id_playa", "fecha_prediccion", "temp_agua", "fecha_ingesta"]].head())
```

    Filas antes: 120
    Filas finales: 60
    Duplicados eliminados: 60



<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>id_playa</th>
      <th>fecha_prediccion</th>
      <th>temp_agua</th>
      <th>fecha_ingesta</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>3301303</td>
      <td>2026-12-07</td>
      <td>14</td>
      <td>2026-12-06 00:37:32Z</td>
    </tr>
    <tr>
      <th>1</th>
      <td>3301303</td>
      <td>2026-12-06</td>
      <td>14</td>
      <td>2026-12-06 00:37:32Z</td>
    </tr>
    <tr>
      <th>2</th>
      <td>3301303</td>
      <td>2026-12-08</td>
      <td>14</td>
      <td>2026-12-06 00:37:32Z</td>
    </tr>
    <tr>
      <th>3</th>
      <td>3301303</td>
      <td>2026-12-05</td>
      <td>15</td>
      <td>2026-12-06 00:37:32Z</td>
    </tr>
    <tr>
      <th>4</th>
      <td>3301403</td>
      <td>2026-12-05</td>
      <td>14</td>
      <td>2026-12-06 00:37:37Z</td>
    </tr>
  </tbody>
</table>
</div>



```python
# MITECO: seleccionar Asturias y dar nombre a las columnas del maestro
es_asturias = df_miteco["Provincia"].str.strip().str.lower().eq("asturias")

maestro_playas = (
    df_miteco.loc[es_asturias, ["Código_IN", "Término_M", "Nombre", "Bandera_az"]]
    .rename(columns={
        "Código_IN": "id_municipio",
        "Término_M": "municipio",
        "Nombre": "nombre_playa",
        "Bandera_az": "tiene_bandera_azul",
    })
    .replace(r"^\s*$", pd.NA, regex=True)
    .copy()
)

maestro_playas["id_municipio"] = (
    maestro_playas["id_municipio"].astype("string").str.strip().str.zfill(5)
)
maestro_playas["tiene_bandera_azul"] = (
    maestro_playas["tiene_bandera_azul"].str.strip().str.lower()
    .map({"sí": True, "no": False}).astype("boolean")
)

# AEMET: leer el catálogo desde S3 conservando los códigos como texto
respuesta = s3_client.get_object(
    Bucket=bucket_name,
    Key="bronce/catalogos/aemet_codigos/v1/playas_codigos.csv",
)
aemet = pd.read_csv(
    io.BytesIO(respuesta["Body"].read()),
    sep=";",
    encoding="latin-1",
    dtype="string",
)

es_asturias_aemet = aemet["NOMBRE_PROVINCIA"].str.strip().str.lower().eq("asturias")
aemet_asturias = aemet.loc[es_asturias_aemet].copy()
aemet_asturias["ID_MUNICIPIO"] = aemet_asturias["ID_MUNICIPIO"].str.strip().str.zfill(5)
aemet_asturias["ID_PLAYA"] = aemet_asturias["ID_PLAYA"].str.strip().str.zfill(7)
aemet_asturias = aemet_asturias.dropna(subset=["ID_PLAYA"]).drop_duplicates("ID_PLAYA")

print("Playas MITECO de Asturias:", len(maestro_playas))
print("Playas AEMET de Asturias:", len(aemet_asturias))
```

    Playas MITECO de Asturias: 208
    Playas AEMET de Asturias: 26



```python
maestro_playas["id_playa"] = pd.Series(pd.NA, index=maestro_playas.index, dtype="string")
maestro_playas["nombre_aemet"] = pd.Series(pd.NA, index=maestro_playas.index, dtype="string")
maestro_playas["match_score"] = float("nan")

for playa in aemet_asturias.itertuples(index=False):
    mismo_municipio = maestro_playas["id_municipio"].eq(playa.ID_MUNICIPIO)
    candidatas = maestro_playas.loc[mismo_municipio, "nombre_playa"].dropna()

    if candidatas.empty or not normalizar_nombre(playa.NOMBRE_PLAYA):
        continue

    # Aquí llamas a tu función una vez por cada candidata del municipio
    puntuaciones = candidatas.map(lambda nombre: similitud(playa.NOMBRE_PLAYA, nombre))
    indice = puntuaciones.idxmax()
    mejor_score = puntuaciones.loc[indice]

    if mejor_score < 0.75:
        continue

    # Si dos playas AEMET eligen la misma fila MITECO, conserva la mayor puntuación
    anterior = maestro_playas.at[indice, "match_score"]
    if pd.isna(anterior) or mejor_score > anterior:
        maestro_playas.at[indice, "id_playa"] = playa.ID_PLAYA
        maestro_playas.at[indice, "nombre_aemet"] = playa.NOMBRE_PLAYA
        maestro_playas.at[indice, "match_score"] = mejor_score

# Comprobación 1: ver qué nombres se han emparejado
emparejadas = maestro_playas.dropna(subset=["id_playa"])
display(emparejadas[["municipio", "nombre_aemet", "nombre_playa", "match_score"]].head())

# Comprobación 2: calcular la tasa sobre todo el catálogo AEMET de Asturias
total = len(aemet_asturias)
aciertos = emparejadas["id_playa"].nunique()
if total:
    print(f"{aciertos} de {total} playas AEMET emparejadas ({aciertos / total:.1%})")
```


<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>municipio</th>
      <th>nombre_aemet</th>
      <th>nombre_playa</th>
      <th>match_score</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>207</th>
      <td>Caravia</td>
      <td>Arenal de Moris</td>
      <td>Arenal de Morís</td>
      <td>1.000000</td>
    </tr>
    <tr>
      <th>485</th>
      <td>Navia</td>
      <td>Navia</td>
      <td>Navia</td>
      <td>1.000000</td>
    </tr>
    <tr>
      <th>487</th>
      <td>Ribadedeva</td>
      <td>La Franca</td>
      <td>La Franca</td>
      <td>1.000000</td>
    </tr>
    <tr>
      <th>512</th>
      <td>Coaña</td>
      <td>Arnielles</td>
      <td>Arnelles</td>
      <td>0.941176</td>
    </tr>
    <tr>
      <th>517</th>
      <td>Colunga</td>
      <td>La Isla</td>
      <td>La Isla</td>
      <td>1.000000</td>
    </tr>
  </tbody>
</table>
</div>


    17 de 26 playas AEMET emparejadas (65.4%)

**:arrow_left: [Volver atras](../pr0302.md)**