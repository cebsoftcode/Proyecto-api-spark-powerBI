import os
from dotenv import load_dotenv

load_dotenv()

RAWG_API_KEY = os.getenv("RAWG_API_KEY")
GIANT_BOMB_API_KEY = os.getenv("GIANT_BOMB_API_KEY")

# GAMES
RAWG_GAMES_BASE_URL = "https://api.rawg.io/api/games?key="
RAWG_GAMES_API_URL = f"{RAWG_GAMES_BASE_URL}{RAWG_API_KEY}"
GIANT_BOMB_GAMES_BASE_URL = "https://www.giantbomb.com/api/games/?api_key="
GIANT_BOMB_GAMES_API_URL = f"{GIANT_BOMB_GAMES_BASE_URL}{GIANT_BOMB_API_KEY}&format=json"

# PLATFORMS
RAWG_PLATFORMS_BASE_URL = "https://api.rawg.io/api/platforms?key="
RAWG_PLATFORMS_API_URL = f"{RAWG_PLATFORMS_BASE_URL}{RAWG_API_KEY}"
GIANT_BOMB_PLATFORMS_BASE_URL = "https://www.giantbomb.com/api/platforms/?api_key="
GIANT_BOMB_PLATFORMS_API_URL = f"{GIANT_BOMB_PLATFORMS_BASE_URL}{GIANT_BOMB_API_KEY}&format=json"

# POKEDEX
POKEMON_SHOWDOWN_API_URL = "https://play.pokemonshowdown.com/data/pokedex.json"

