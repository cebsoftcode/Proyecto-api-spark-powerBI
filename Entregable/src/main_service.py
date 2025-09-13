import requests
import pandas as pd
import xmltodict
import os
import datetime
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
import unicodedata
import re
import ast
from pathlib import Path
import json

# Cargar .env desde el mismo directorio que este archivo
dotenv_path = Path(__file__).resolve().parent / '.env'
load_dotenv(dotenv_path=dotenv_path)

# Construir la URL de conexión usando las variables de entorno
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_NAME")

DB_URL = f"mysql+pymysql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
engine = create_engine(DB_URL)


def log_carga(origen, archivo, registros, fecha_inicio, fecha_fin, estado="OK", detalle_error=None):
    """Guarda el log de la carga en la tabla log_cargas."""
    with engine.begin() as conn:
        query = text(
            """
            INSERT INTO log_cargas (
                origen, archivo, registros,
                fecha_inicio, fecha_fin,
                estado, detalle_error
            )
            VALUES (
                :origen, :archivo, :registros,
                :fecha_inicio, :fecha_fin,
                :estado, :detalle_error
            )
            """
        )
        conn.execute(
            query,
            {
                "origen": origen,
                "archivo": archivo,
                "registros": registros,
                "fecha_inicio": fecha_inicio,
                "fecha_fin": fecha_fin,
                "estado": estado,
                "detalle_error": detalle_error
            },
        )
    print(f"[INFO] Log insertado en BBDD: {archivo} | Estado: {estado}")


def consultar_api(url: str, origen: str):
    """Consume una API (JSON o XML), guarda en Parquet y loguea la carga."""
    fecha_inicio = datetime.datetime.now()
    try:
        headers = {"User-Agent": "Mozilla/5.0"}
        response = requests.get(url, headers=headers)
        response.raise_for_status()

        content_type = response.headers.get("Content-Type", "").lower()

        # Detectar y convertir los datos según el tipo
        if (
            "application/json" in content_type
            or response.text.strip().startswith("{")
            or response.text.strip().startswith("[")
        ):
            data = response.json()

            # ✅ Comprobamos si hay 'results' y es una lista
            if "results" in data and isinstance(data["results"], list):
                df = pd.json_normalize(data["results"])
            elif "results" in data and isinstance(data["results"], dict):
                df = pd.json_normalize([data["results"]])
            else:
                # Si no hay 'results' o es otra cosa, guardar todo por seguridad
                df = pd.json_normalize([data])

        elif (
            "application/xml" in content_type
            or "text/xml" in content_type
            or response.text.strip().startswith("<")
        ):
            xml_data = xmltodict.parse(response.content)
            df = pd.json_normalize(xml_data)
        else:
            raise ValueError(f"[ERROR] Formato no soportado: {content_type}")

        # Guardar DataFrame como parquet y loguear la carga
        archivo = convertir_a_parquet(df, origen)

        fecha_fin = datetime.datetime.now()
        log_carga(origen, archivo, len(df), fecha_inicio, fecha_fin)
        print(f"[INFO] Datos consumidos y guardados: {archivo}")
        return df

    except Exception as e:
        print(f"[ERROR] Fallo al consultar API: {e}")
        fecha_fin = datetime.datetime.now()
        detalle_error_json = json.dumps(e)
        log_carga(origen, archivo="N/A", registros=0, fecha_inicio=fecha_inicio, fecha_fin=fecha_fin, estado="ERROR", detalle_error=detalle_error_json)
        raise


def consultar_json(url: str, origen: str):
    """Consume una API (JSON o XML), guarda en Parquet y loguea la carga."""
    fecha_inicio = datetime.datetime.now()
    try:
        headers = {"User-Agent": "Mozilla/5.0"}
        response = requests.get(url, headers=headers)
        response.raise_for_status()

        content_type = response.headers.get("Content-Type", "").lower()
        data = response.json()
        df = pd.json_normalize(data.values())

        # Guardar DataFrame como parquet y loguear la carga
        archivo = convertir_a_parquet(df, origen)

        fecha_fin = datetime.datetime.now()
        log_carga(origen, archivo, len(df), fecha_inicio, fecha_fin)
        print(f"[INFO] Datos consumidos y guardados: {archivo}")
        return df
    except Exception as e:
        print(f"[ERROR] Fallo al consultar API: {e}")
        fecha_fin = datetime.datetime.now()
        detalle_error_json = json.dumps(e)
        log_carga(origen, archivo="N/A", registros=0, fecha_inicio=fecha_inicio, fecha_fin=fecha_fin, estado="ERROR", detalle_error=detalle_error_json)
        print(f"[ERROR] Fallo al consultar API: {e}")
        raise


def consultar_api_completa(url: str, origen: str):
    print("[INFO] Iniciando consulta a la API...")
    """Consume una API (JSON o XML), maneja paginación, guarda en Parquet y loguea la carga."""
    fecha_inicio = datetime.datetime.now()
    try:
        headers = {"User-Agent": "Mozilla/5.0"}
        datos_totales = []

        while url:
            response = requests.get(url, headers=headers)
            response.raise_for_status()

            content_type = response.headers.get("Content-Type", "").lower()

            if "application/json" in content_type or response.text.strip().startswith("{"):
                data = response.json()

                # Extraer resultados
                results = data.get("results", [])
                if isinstance(results, dict):  # fallback raro
                    results = [results]

                datos_totales.extend(results)

                # 🔁 RAWG → usa campo "next" para paginación
                if "next" in data:
                    url = data["next"]
                # 🔁 Giant Bomb → usa offset + limit
                elif (
                    "offset" in data
                    and "limit" in data
                    and "number_of_total_results" in data
                ):
                    current_offset = data["offset"]
                    limit = data["limit"]
                    total = data["number_of_total_results"]
                    new_offset = current_offset + limit

                    if new_offset < total:
                        url = update_offset(url, new_offset)
                    else:
                        url = None
                else:
                    url = None  

            elif "application/xml" in content_type or response.text.strip().startswith("<"):
                xml_data = xmltodict.parse(response.content)
                datos_totales.extend(xml_data if isinstance(xml_data, list) else [xml_data])
                url = None 

            else:
                raise ValueError(f"[ERROR] Formato no soportado: {content_type}")

        # Crear DataFrame final
        df = pd.json_normalize(datos_totales)
        archivo = convertir_a_parquet(df, origen)

        fecha_fin = datetime.datetime.now()
        log_carga(origen, archivo, len(df), fecha_inicio, fecha_fin)
        print(f"[INFO] Datos consumidos y guardados: {archivo}")
        return df
    except Exception as e:
        fecha_fin = datetime.datetime.now()
        detalle_error_json = json.dumps(e)
        log_carga(origen, archivo="N/A", registros=0, fecha_inicio=fecha_inicio, fecha_fin=fecha_fin, estado="ERROR", detalle_error=detalle_error_json)
        print(f"[ERROR] Fallo al consultar API: {e}")
        raise

def  consultar_giant_bomb_por_lista(lugares, base_url, origen: str):
    print("[INFO] Iniciando consulta a la API de Giant Bomb por lista...")
    fecha_inicio = datetime.datetime.now()
    resultados = []
    errores = []

    for lugar in lugares:
        url = f"{base_url}{lugar}"
        try:
            print(f"[INFO] Consultando {lugar} en {url}...")
            headers = {"User-Agent": "Mozilla/5.0"}
            response = requests.get(url, headers=headers)
            response.raise_for_status()  # Lanza un error si la respuesta no es 2xx
            data = response.json()            
            df_lugar = pd.json_normalize(data['results'])
            resultados.append(df_lugar)
        except requests.exceptions.RequestException as e:
            error = f"Error al consultar {lugar}: {e}"
            errores.append(error)

    if resultados:
        df_final = pd.concat(resultados, ignore_index=True)
    else:
        df_final = pd.DataFrame()
    
    archivo = convertir_a_parquet(df_final, origen)
    fecha_fin = datetime.datetime.now()
    if len(errores) > 0:
        detalle_error_json = json.dumps(errores)
        log_carga(origen, archivo="N/A", registros=len(resultados), fecha_inicio=fecha_inicio, fecha_fin=fecha_fin, estado="ERROR", detalle_error=detalle_error_json)
        print(f"[ERROR] Fallos al consultar algunos lugares: {errores}")
    else:
        log_carga(origen, archivo, len(df_final), fecha_inicio, fecha_fin)

    # Unificamos los JSONs: si son objetos, puedes adaptarlo según el formato
    return df_final


def update_offset(base_url: str, new_offset: int) -> str:
    print("[INFO] Actualizando offset en la URL...")
    """Actualiza el parámetro offset de una URL."""
    from urllib.parse import urlparse, parse_qs, urlencode, urlunparse

    parsed = urlparse(base_url)
    qs = parse_qs(parsed.query)
    qs["offset"] = [str(new_offset)]
    new_query = urlencode(qs, doseq=True)
    return urlunparse(parsed._replace(query=new_query))


def convertir_a_parquet(df: pd.DataFrame, origen: str) -> str:
    """Guarda un DataFrame como archivo Parquet, manejando listas y diccionarios."""
    df = df.copy()  # evitar modificar el DataFrame original

    for col in df.columns:
        if df[col].apply(lambda x: isinstance(x, (list, dict))).any():
            df[col] = df[col].apply(str)

    fecha = datetime.datetime.now()
    archivo = f"{origen.lower()}.parquet"
    ruta_archivo = f"data/{archivo}"
    os.makedirs("data", exist_ok=True)

    try:
        df.to_parquet(ruta_archivo, index=False)
        print(f"[INFO] Archivo Parquet creado: {archivo}")
    except Exception as e:
        print(f"[ERROR] Error al guardar Parquet: {e}")
        raise

    return archivo

def obtener_columna_como_lista(archivo_parquet, nombre_columna):
    try:
        df = pd.read_parquet(archivo_parquet)
        if nombre_columna not in df.columns:
            raise ValueError(f"La columna '{nombre_columna}' no existe en el archivo.")
        
        # Convertir cada valor a string, quitar NaNs y reemplazar espacios por '+'
        return df[nombre_columna].dropna().astype(str).apply(lambda x: x.replace(" ", "+")).tolist()
    
    except Exception as e:
        print(f"Error al leer el archivo o la columna: {e}")
        return []

def normalize_column_name(col_name):
    nfkd = unicodedata.normalize('NFKD', col_name)
    no_accents = "".join([c for c in nfkd if not unicodedata.combining(c)])
    no_spaces = re.sub(r'\s+', '_', no_accents)
    return re.sub(r'[^\w]', '_', no_spaces.lower())

# UDF para extraer los "name" desde el string
def extract_names_from_games(games_str):
    try:
        # Convertimos el string a lista de dicts usando ast.literal_eval
        games_list = ast.literal_eval(games_str)
        return [game["name"] for game in games_list if "name" in game]
    except Exception:
        return []
    
def extract_names_from_genres(genres_str):
    try:
        genres_list = ast.literal_eval(genres_str)
        return [genre["name"] for genre in genres_list if "name" in genre]
    except Exception:
        return []
    
def extract_names_from_platforms(platforms_str):
    try:
        platforms_list = ast.literal_eval(platforms_str)
        return [p["platform"]["name"] for p in platforms_list if "platform" in p and "name" in p["platform"]]
    except Exception:
        return []

def extract_ratings(ratings_string):
    try:
        if ratings_string is None or ratings_string == "":
            return None
            
        # Convertir el string a lista usando eval
        ratings_array = eval(ratings_string)
        
        # Extraer los datos
        result = {item['title']: item['count'] for item in ratings_array if 'title' in item and 'count' in item}
        
        # IMPORTANTE: Convertir a JSON string para MySQL
        return json.dumps(result)
        
    except Exception as e:
        print(f"Error en extract_ratings: {e}")
        print(f"Contenido problemático: {ratings_string}")
        return None

def extract_company_name(company_string):
    try:
        if company_string is None or company_string == "":
            return None
            
        # Si ya es un diccionario de Python (string representation)
        if isinstance(company_string, str) and company_string.startswith('{'):
            # Convertir comillas simples a dobles para JSON válido
            company_json = company_string.replace("'", '"')
            company_dict = json.loads(company_json)
        else:
            # Si viene como eval string
            company_dict = eval(company_string)
        
        # Extraer solo el nombre
        return company_dict.get('name', None)
        
    except Exception as e:
        print(f"Error en extract_company_name: {e}")
        print(f"Contenido problemático: {company_string}")
        return None