"""Búsqueda semántica del pipeline Medallón (Hacker News) — §4 Gold #4.

Implementa `semantic_search(query, top_k=3)`: embebe la consulta con el **mismo**
modelo del corpus (`sentence-transformers/all-MiniLM-L6-v2`), la **L2-normaliza**
(igual que los vectores del corpus en Gold), consulta el índice FAISS
`IndexIDMap(IndexFlatIP(384))` persistido y recupera los metadatos de cada
`item_id` desde SQLite (`silver_stories` / `silver_jobs`), según el `entity_type`
registrado en `gold_embeddings`.

Reutiliza sin duplicar la infraestructura de Gold:
  * `src.gold._get_model()`      -> carga perezosa del `SentenceTransformer` (mismo `MODEL_NAME`).
  * `src.gold.load_faiss_index()`-> carga el índice FAISS persistido.
  * `src.gold._import_faiss()`   -> import diferido de `faiss` (para `normalize_L2`).
Y `src.config.get_connection()` para leer los metadatos de Silver.

**Score = similitud coseno.** El índice usa producto interno (`IndexFlatIP`) sobre
vectores L2-normalizados, de modo que el inner product que FAISS devuelve **ya es**
el coseno; mayor score = más relevante. Los resultados se ordenan por relevancia
descendente (orden nativo de FAISS).

Import sin red / carga perezosa: el modelo y `faiss` se cargan **dentro** de
`semantic_search` (reusando los helpers diferidos de Gold), por lo que
`import src.search` no descarga el modelo ni requiere `faiss`/`sentence-transformers`
instalados.

Ver `docs/PRD.md` §4 Gold #4.
"""

from __future__ import annotations

import logging
import sqlite3
from typing import Optional

import numpy as np

from src.config import get_connection
from src.gold import EMBEDDING_DIM  # noqa: F401  (dim del espacio; documental)
from src.gold import MODEL_NAME  # noqa: F401  (mismo modelo que el corpus)

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------- #
# Recuperación de metadatos por entity_type (§4 Gold #4)
# --------------------------------------------------------------------------- #
def _fetch_metadata(
    conn: sqlite3.Connection, item_id: int, entity_type: str
) -> tuple[Optional[str], Optional[str]]:
    """Devuelve `(title, url)` del ítem leyendo la tabla Silver que corresponda.

    * `story` -> `silver_stories` (tiene `title` y `url`).
    * `job`   -> `silver_jobs`    (tiene `title` y `url`).
    * `comment`/otros -> sin columnas de título/url en el scope: `(None, None)`.
      (Gold solo indexa stories/jobs, pero se maneja defensivamente para no romper.)
    """
    if entity_type == "story":
        row = conn.execute(
            "SELECT title, url FROM silver_stories WHERE id = ?", (item_id,)
        ).fetchone()
    elif entity_type == "job":
        row = conn.execute(
            "SELECT title, url FROM silver_jobs WHERE id = ?", (item_id,)
        ).fetchone()
    else:
        return (None, None)

    if row is None:
        return (None, None)
    return (row[0], row[1])


# --------------------------------------------------------------------------- #
# Búsqueda semántica (§4 Gold #4)
# --------------------------------------------------------------------------- #
def semantic_search(query: str, top_k: int = 3) -> list[dict]:
    """Busca las `top_k` publicaciones más relevantes para `query` (coseno).

    Proceso (§4 Gold #4):
      1. Embebe `query` con el **mismo** modelo del corpus (`MODEL_NAME`).
      2. Aplica `faiss.normalize_L2` (misma normalización que los vectores Gold).
      3. Consulta el índice FAISS `IndexIDMap` persistido -> top-`top_k` `item_id`.
      4. Para cada `item_id`, lee `entity_type` de `gold_embeddings` y recupera
         `title`/`url` de la tabla Silver correspondiente.

    Carga perezosa: el modelo y `faiss` se cargan aquí (via helpers de `gold.py`),
    no al importar el módulo.

    Devuelve una lista de dicts ordenada por relevancia **descendente**, cada uno
    con las claves: `item_id` (int), `title` (str|None), `url` (str|None),
    `entity_type` (str), `score` (float, similitud coseno). Lista vacía si el
    índice está vacío o `top_k <= 0`.
    """
    if top_k <= 0:
        return []

    # Imports/carga diferidos — reusa la infraestructura de Gold (sin duplicar).
    from src.gold import _get_model, _import_faiss, load_faiss_index

    faiss = _import_faiss()
    index = load_faiss_index()
    if index.ntotal == 0:
        logger.info("Índice FAISS vacío; semantic_search devuelve [].")
        return []

    # 1) Embebe la query con el MISMO modelo del corpus.
    model = _get_model()
    query_vec = model.encode(
        [query], convert_to_numpy=True, show_progress_bar=False
    )
    query_vec = np.asarray(query_vec, dtype="float32")

    # 2) Normalización L2 idéntica a la del corpus -> inner product == coseno.
    faiss.normalize_L2(query_vec)

    # 3) Consulta FAISS: `ids` son los item_id nativos (IndexIDMap).
    k = min(top_k, index.ntotal)
    scores, ids = index.search(query_vec, k)

    # 4) Recupera metadatos por entity_type desde SQLite.
    conn = get_connection()
    try:
        entity_types: dict[int, str] = dict(
            conn.execute(
                "SELECT item_id, entity_type FROM gold_embeddings"
            ).fetchall()
        )

        results: list[dict] = []
        for score, item_id in zip(scores[0], ids[0]):
            if item_id == -1:  # relleno de FAISS cuando hay menos vectores que k
                continue
            item_id = int(item_id)
            entity_type = entity_types.get(item_id, "unknown")
            title, url = _fetch_metadata(conn, item_id, entity_type)
            results.append(
                {
                    "item_id": item_id,
                    "title": title,
                    "url": url,
                    "entity_type": entity_type,
                    "score": float(score),  # inner product == coseno
                }
            )
    finally:
        conn.close()

    # FAISS ya devuelve por relevancia desc; se mantiene ese orden.
    return results
