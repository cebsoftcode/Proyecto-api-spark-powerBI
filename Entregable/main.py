from src.main_service import consultar_api, consultar_api_completa, consultar_json, obtener_columna_como_lista, consultar_giant_bomb_por_lista
from src.config import *

def main():
    # Datos de juegos
    consultar_api(RAWG_GAMES_API_URL, "rawg_games_P1")
    lista = obtener_columna_como_lista("data/rawg_games_p1.parquet", "name")
    consultar_giant_bomb_por_lista(lista,GIANT_BOMB_GAMES_API_URL+"&filter=name:", "giant_bomb_games_P1")
    
    # Datos de plataformas
    consultar_api(RAWG_PLATFORMS_API_URL, "rawg_platforms_P1")
    lista = obtener_columna_como_lista("data/rawg_platforms_p1.parquet", "name")
    consultar_giant_bomb_por_lista(lista,GIANT_BOMB_PLATFORMS_API_URL+"&filter=name:", "giant_bomb_platforms_P1")

    # Datos de poledex
    consultar_json(POKEMON_SHOWDOWN_API_URL, "pokemon_showdown_pokedex_P1")

if __name__ == "__main__":
    main()