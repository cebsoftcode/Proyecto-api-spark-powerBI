from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp,
    udf,
    concat_ws,
)
from pyspark.sql.types import (
    StringType,
    DecimalType,
    IntegerType,
    DateType,
)
from src.config import RAWG_GAMES_BASE_URL, GIANT_BOMB_GAMES_BASE_URL
from dotenv import load_dotenv
import os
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

    df = transform_to_games_schema(df, source=source_name, endpoint=endpoint_url)

    # Eliminar duplicados
    df = (
        df.dropDuplicates()
    )

    # Buscar columnas que contienen "date"
    date_columns = [c for c in df.columns if "date" in c.lower()]

    # Aplicar cast a DateType para cada una
    for date_col in date_columns:
        df = df.withColumn(date_col, col(date_col).cast(DateType()))

    return df


def transform_to_games_schema(df, source: str, endpoint: str):

    # Obtener la descripción del juego
    if "description" not in df.columns:
        df = df.withColumn("description", lit(None).cast(StringType()))
    else:
        df = df.withColumn("description", df["description"])

    # Obtener la fecha de lanzamiento
    if "original_release_date" in df.columns:
        df = df.withColumn("release_date", df["original_release_date"])
    elif "released" in df.columns:
        df = df.withColumn("release_date", df["released"])
    else:
        df = df.withColumn("release_date", lit(None).cast(DateType()))

    # Obtener los géneros
    if "genres" not in df.columns:
        df = df.withColumn("genres", lit(None).cast(StringType()))
    else:
        # Registrar el UDF
        extract_names_udf = udf(extract_names_from_genres, StringType())
        df = df.withColumn("genres", extract_names_udf("genres"))

    # Obtener los ratings
    if "rating" not in df.columns:
        df = df.withColumn(
            "rating", lit(None).cast(DecimalType())
        )  # Cambié ArrayType por DecimalType
    else:
        df = df.withColumn("rating", df["rating"])
    if "rating_top" not in df.columns:
        df = df.withColumn(
            "rating_top", lit(None).cast(DecimalType())
        )  # Cambié ArrayType por LongType
    else:
        df = df.withColumn("rating_top", df["rating_top"])

    if "ratings" not in df.columns:
        df = df.withColumn("ratings", lit(None).cast(StringType()))
    else:
        # UDF que devuelve STRING directamente
        ratings_udf = udf(extract_ratings, StringType())
        df = df.withColumn("ratings", ratings_udf("ratings"))

    # Obtener reviews_count
    if "reviews_count" in df.columns:
        df = df.withColumn("reviews_count", df["reviews_count"])
    elif "number_of_user_reviews" in df.columns:
        df = df.withColumn("reviews_count", df["number_of_user_reviews"])
    else:
        df = df.withColumn(
            "reviews_count", lit(None).cast(IntegerType())
        )  # Cambié DateType por LongType

    extract_platforms_udf = udf(extract_names_from_platforms, StringType())
    df = df.withColumn("platforms", extract_platforms_udf("platforms"))

    df = df.withColumn("source", lit(source))
    df = df.withColumn("fetch_date", current_timestamp())
    df = df.withColumn("endpoint", lit(endpoint))

    # print("==============Esquema completo antes del select:")
    # df.printSchema()
    # print("==============Columnas disponibles:", df.columns)
    # df.select("ratings").show(5, False)  # Ver el contenido de ratings

    df_resultado = df.select(
        "name",
        "description",
        "platforms",
        "release_date",
        "genres",
        "rating",
        "rating_top",
        "ratings",
        "reviews_count",
        "source",
        "fetch_date",
        "endpoint",
    )

    return df_resultado


# RAWG
rawg_path = "data/rawg_games_p1.parquet"
df_rawg = spark.read.parquet(rawg_path)
df_rawg_final = clean_dataframe(
    df_rawg, source_name="RAWG", endpoint_url=RAWG_GAMES_BASE_URL
)

# Giant Bomb
giantbomb_path = "data/giant_bomb_games_p1.parquet"
df_gb = spark.read.parquet(giantbomb_path)
df_gb_final = clean_dataframe(
    df_gb, source_name="Giant Bomb", endpoint_url=GIANT_BOMB_GAMES_BASE_URL
)

# Unión de ambos
df_final = df_rawg_final.unionByName(df_gb_final)
df_final_cleaned = df_final.withColumn(
    "platforms_str", concat_ws(",", "platforms")
).drop("platforms")
df_final_cleaned = df_final.withColumn("genres_str", concat_ws(",", "genres")).drop(
    "genres"
)

df_final.write.format("jdbc").option(
    "url", f"jdbc:mysql://{DB_HOST}:{DB_PORT}/" + DB_NAME
).option("dbtable", "games").option("user", DB_USER).option(
    "password", DB_PASSWORD
).option(
    "driver", "com.mysql.cj.jdbc.Driver"
).mode(
    "append"
).save()
