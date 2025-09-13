from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp, udf, get_json_object
from pyspark.sql.types import (
    ArrayType,
    StringType,
    DecimalType,
    IntegerType,
    DateType,
    BooleanType,
)
import unicodedata
import re
from src.config import RAWG_PLATFORMS_BASE_URL, GIANT_BOMB_PLATFORMS_BASE_URL
from dotenv import load_dotenv
import os
from sqlalchemy import create_engine, text
from src.main_service import normalize_column_name, extract_names_from_games, extract_company_name

# Cargar variables desde el .env
load_dotenv()

# Construir la URL de conexión usando las variables de entorno
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_NAME")

spark = (
    SparkSession.builder.appName("Carga de datos")
    .config("spark.jars", "data/mysql-connector-j-9.3.0/mysql-connector-j-9.3.0.jar")
    .getOrCreate()
)


def clean_dataframe(df, source_name, endpoint_url):
    # Normalizar nombres de columnas
    for old_col in df.columns:
        df = df.withColumnRenamed(old_col, normalize_column_name(old_col))

    df = transform_to_platforms_schema(df, source=source_name, endpoint=endpoint_url)

    # Eliminar duplicados
    df = (
        df.dropDuplicates()
    )  # ← CAMBIO AQUÍ: eliminar toda la lógica de columns_without_map

    # Buscar columnas que contienen "date"
    date_columns = [c for c in df.columns if "date" in c.lower()]

    # Aplicar cast a DateType para cada una
    for date_col in date_columns:
        df = df.withColumn(date_col, col(date_col).cast(DateType()))

    return df


def transform_to_platforms_schema(df, source: str, endpoint: str):
    # Empezar con el DataFrame original y ir agregando/transformando columnas

    # Obtener la descripcion
    if "description" not in df.columns:
        df = df.withColumn("description", lit(None).cast(StringType()))
    else:
        df = df.withColumn("description", df["description"])

    # Obtener la cantidad de juegos
    if "games_count" not in df.columns:
        df = df.withColumn("games_count", lit(None).cast(IntegerType()))
    else:
        df = df.withColumn("games_count", df["games_count"])

    # Obtener la lista de juegos
    if "games" not in df.columns:
        df = df.withColumn("games", lit(None).cast(StringType()))
    else:
        # Registrar el UDF
        extract_names_udf = udf(extract_names_from_games, StringType())
        df = df.withColumn("games", extract_names_udf("games"))

    # Obtener la compañía
    if "company_name" not in df.columns:
        df = df.withColumn("company_name", lit(None).cast(StringType()))
    else:
        df = df.withColumn("company_name", df["company_name"])
        # función para establecer una columna con el nombre de la compañía
        # df = df.withColumn("companie_name", df["companie_name"])
        # extract_company_udf = udf(extract_company_name, StringType())
        # df = df.withColumn("company_name", extract_company_udf("company"))
    # Obtener el soporte con el online
    if "online_support" not in df.columns:
        df = df.withColumn("online_support", lit(None).cast(BooleanType()))
    else:
        df = df.withColumn("online_support", df["online_support"])

    # Obtener el precio original
    if "original_price" not in df.columns:
        df = df.withColumn("original_price", lit(None).cast(DecimalType()))
    else:
        df = df.withColumn("original_price", df["original_price"])

    # Obtener la fecha de lanzamiento
    if "release_date" not in df.columns:
        df = df.withColumn("release_date", lit(None).cast(DateType()))
    else:
        df = df.withColumn("release_date", df["release_date"])

    # Obtener la fecha de la ultima actualización
    if "date_last_update" not in df.columns:
        df = df.withColumn("date_last_update", lit(None).cast(DateType()))
    else:
        df = df.withColumn("date_last_update", df["date_last_update"])

    df = df.withColumn("source", lit(source))
    df = df.withColumn("fetch_date", current_timestamp())
    df = df.withColumn("endpoint", lit(endpoint))

    df_resultado = df.select(
        "name",
        "description",
        "games_count",
        "games",
        "company_name",
        "online_support",
        "original_price",
        "release_date",
        "date_last_update",
        "source",
        "fetch_date",
        "endpoint",
    )

    return df_resultado


# RAWG
rawg_path = "data/rawg_platforms_p1.parquet"
df_rawg = spark.read.parquet(rawg_path)
df_rawg_final = clean_dataframe(
    df_rawg, source_name="RAWG", endpoint_url=RAWG_PLATFORMS_BASE_URL
)

# Giant Bomb
giantbomb_path = "data/giant_bomb_platforms_p1.parquet"
df_gb = spark.read.parquet(giantbomb_path)
df_gb_final = clean_dataframe(
    df_gb, source_name="Giant Bomb", endpoint_url=GIANT_BOMB_PLATFORMS_BASE_URL
)

# Unión de ambos
df_final = df_rawg_final.unionByName(df_gb_final)

df_final.write.format("jdbc").option(
    "url", f"jdbc:mysql://{DB_HOST}:{DB_PORT}/" + DB_NAME
).option("dbtable", "platforms").option("user", DB_USER).option(
    "password", DB_PASSWORD
).option(
    "driver", "com.mysql.cj.jdbc.Driver"
).mode(
    "append"
).save()
