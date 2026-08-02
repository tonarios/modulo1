"""Configuración central del pipeline Medallón (Hacker News).

Rutas (pathlib, resueltas contra la raíz del repo), endpoints de la API pública
de Hacker News, constantes de scope (§2.1), parámetros de red (§2.2 Resiliencia)
y el helper `get_connection()` que habilita FK por conexión (§2.2 Persistencia).

Ver `docs/PRD.md` §2.1, §2.2 y §5.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

# --------------------------------------------------------------------------- #
# Rutas (resueltas relativas a la raíz del repo: parent de src/)
# --------------------------------------------------------------------------- #
PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent
DATA_DIR: Path = PROJECT_ROOT / "data"
DB_PATH: Path = DATA_DIR / "medallion.db"
FAISS_INDEX_PATH: Path = DATA_DIR / "faiss.index"

# --------------------------------------------------------------------------- #
# Endpoints de la API de Hacker News (Firebase, HTTPS GET público, §2.2)
# --------------------------------------------------------------------------- #
HN_API_BASE: str = "https://hacker-news.firebaseio.com/v0"

TOPSTORIES_URL: str = f"{HN_API_BASE}/topstories.json"
ASKSTORIES_URL: str = f"{HN_API_BASE}/askstories.json"
JOBSTORIES_URL: str = f"{HN_API_BASE}/jobstories.json"

# Mapa nombre-de-endpoint -> URL para las listas semilla (§4 Bronze).
STORY_LIST_ENDPOINTS: dict[str, str] = {
    "topstories": TOPSTORIES_URL,
    "askstories": ASKSTORIES_URL,
    "jobstories": JOBSTORIES_URL,
}


def item_url(item_id: int) -> str:
    """URL del endpoint `item/{id}.json` para un ítem nativo de HN."""
    return f"{HN_API_BASE}/item/{item_id}.json"


# --------------------------------------------------------------------------- #
# Constantes de scope (§2.1)
# --------------------------------------------------------------------------- #
TOP_N_STORIES: int = 50   # primeras N historias de cada lista (top/ask/job)
ROOT_COMMENTS: int = 5    # primeros N comentarios de nivel raíz por historia

# --------------------------------------------------------------------------- #
# Parámetros de red / resiliencia (§2.2 Resiliencia de Red)
# --------------------------------------------------------------------------- #
HTTP_TIMEOUT: int = 10          # segundos, timeout explícito por request
HTTP_MAX_RETRIES: int = 3       # reintentos ante 5xx / timeout / conexión
HTTP_BACKOFF_BASE: float = 0.5  # segundos; espera = base * (2 ** intento)


# --------------------------------------------------------------------------- #
# Conexión SQLite con claves foráneas habilitadas por conexión (§2.2)
# --------------------------------------------------------------------------- #
def get_connection(db_path: Path | str = DB_PATH) -> sqlite3.Connection:
    """Abre una conexión SQLite a `db_path` y activa `PRAGMA foreign_keys`.

    SQLite desactiva las FK por defecto y el PRAGMA es por-conexión, así que se
    ejecuta en cada conexión antes de devolverla. Garantiza que `data/` exista.
    """
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA foreign_keys = ON")
    return conn
