from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp,
    monotonically_increasing_id,
    udf,
    concat_ws,
    to_json,
    concat,
    lower,
    regexp_replace,
    array_contains,
    when,
)
from pyspark.sql.types import (
    ArrayType,
    StringType,
    DecimalType,
    IntegerType,
    DateType,
    MapType,
)
import unicodedata
import re
from src.config import RAWG_GAMES_BASE_URL, GIANT_BOMB_GAMES_BASE_URL, POKEMON_SHOWDOWN_API_URL
from dotenv import load_dotenv
import os
from sqlalchemy import create_engine, text
from src.main_service import (
    normalize_column_name,
    extract_names_from_genres,
    extract_ratings,
    extract_names_from_platforms,
)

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

    df = transform_to_pokemon_schema(df, source=source_name, endpoint=endpoint_url)

    # Eliminar duplicados SIN excluir ratings
    df = (
        df.dropDuplicates()
    )  # ← CAMBIO AQUÍ: eliminar toda la lógica de columns_without_map

    return df


def transform_to_pokemon_schema(df, source: str, endpoint: str):
    base_url = "https://img.pokemondb.net/artwork/large/"
    df = df.withColumn(
        "foto",
        concat(
            lit(base_url),
            # Convierte a minúsculas
            lower(
                # Reemplaza apóstrofes, espacios y puntos por nada o guion si quieres
                regexp_replace(
                    regexp_replace(
                        regexp_replace(
                            col("name"), "[’'.]", ""
                        ),  # elimina apóstrofes y puntos
                        " ",
                        "-",
                    ),
                    "[^a-zA-Z0-9-]",
                    "",  # elimina cualquier otro carácter raro
                )
            ),
            lit(".jpg"),
        ),
    )

    df = df.withColumn("name", df["name"])
    df = df.withColumn("num", df["num"])
    df = df.withColumn("types", df["types"])
    df = df.withColumn("gender_m", df["genderratio_m"])
    df = df.withColumn("gender_f", df["genderratio_f"])
    df = df.withColumn("hp", df["basestats_hp"])
    df = df.withColumn("atk", df["basestats_atk"])
    df = df.withColumn("def", df["basestats_def"])
    df = df.withColumn("spa", df["basestats_spa"])
    df = df.withColumn("spd", df["basestats_spd"])
    df = df.withColumn("spe", df["basestats_spe"])
    df = df.withColumn("abilities_0", df["abilities_0"])
    df = df.withColumn("abilities_h", df["abilities_h"])
    df = df.withColumn("weight_kg", df["weightkg"])
    df = df.withColumn("height_m", df["heightm"])
    df = df.withColumn("color", df["color"])
    df = df.withColumn("prevo", df["prevo"])
    df = df.withColumn("evo_level", df["evolevel"])
    df = df.withColumn("evos", df["evos"])
    df = df.withColumn("egg_groups", df["egggroups"])
    df = df.withColumn("tier", df["tier"])

    df = df.withColumn("source", lit(source))
    df = df.withColumn("fetch_date", current_timestamp())
    df = df.withColumn("endpoint", lit(endpoint))

    # print("==============Esquema completo antes del select:")
    # df.printSchema()
    # print("==============Columnas disponibles:", df.columns)
    # df.select("ratings").show(5, False)  # Ver el contenido de ratings

    df_resultado = df.select(
        "foto",
        "name",
        "num",
        "types",
        "gender_m",
        "gender_f",
        "hp",
        "atk",
        "def",
        "spa",
        "spd",
        "spe",
        "abilities_0",
        "abilities_h",
        "weight_kg",
        "height_m",
        "color",
        "prevo",
        "evo_level",
        "evos",
        "egg_groups",
        "tier",
        "source",
        "fetch_date",
        "endpoint",
    )

    return df_resultado


# RAWG
pokemon_path = "data/pokemon_showdown_pokedex_p1.parquet"
df = spark.read.parquet(pokemon_path)
df_final = clean_dataframe(
    df, source_name="POKEMON SHOWDOWN", endpoint_url=POKEMON_SHOWDOWN_API_URL
)

df_final.write.format("jdbc").option(
    "url", f"jdbc:mysql://{DB_HOST}:{DB_PORT}/" + DB_NAME
).option("dbtable", "pokemon").option("user", DB_USER).option(
    "password", DB_PASSWORD
).option(
    "driver", "com.mysql.cj.jdbc.Driver"
).mode(
    "append"
).save()
