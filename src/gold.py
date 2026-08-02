"""Capa Gold del pipeline Medallón (Hacker News) — vectorización y búsqueda semántica.

Consolida el texto de cada entidad de Silver (`silver_stories` / `silver_jobs`),
genera embeddings con `sentence-transformers/all-MiniLM-L6-v2` (384 dims) y los
persiste como **BLOB `float32`** en `gold_embeddings` (SQLite = fuente de verdad).
Sobre esos vectores se **reconstruye** un índice FAISS `IndexIDMap(IndexFlatIP(384))`
con vectores **L2-normalizados** (coseno), persistido en `FAISS_INDEX_PATH`.

Decisiones de diseño (§4 Gold):
  * **Document builder (§4 #1):** story = `título + text? + textos de comentarios
    raíz`; job = `título + text?`. Los comentarios se concatenan **solo** para
    stories. Los campos ausentes se omiten sin dejar separadores vacíos.
  * **Idempotencia por hash (§4 #3 / §2.2, conteo estable):** UPSERT por `item_id`
    (PK natural). Se calcula `text_hash = SHA-256(consolidated_text)` y se compara
    con lo persistido: si coincide → **se salta** la re-embebición (sin_cambio);
    si cambió → se **regenera** el embedding y se **actualiza in-place**
    (`vectores_actualizados`); nunca se insertan filas duplicadas
    (`vectores_nuevos = 0` en reproceso).
  * **SQLite = fuente de verdad:** el vector se guarda como `BLOB` vía
    `np.ndarray.astype('float32').tobytes()`; se reconstruye con
    `np.frombuffer(blob, dtype='float32')`. FAISS se reconstruye desde estos BLOBs.
  * **FAISS (§4 #4):** `IndexIDMap(IndexFlatIP(384))` mapea el `item_id` nativo
    como id de FAISS; los vectores se **L2-normalizan** (`faiss.normalize_L2`)
    antes de indexarse, para que el producto interno equivalga a coseno.

Import sin red / carga perezosa: el módulo importa usando solo stdlib + numpy +
`src.config`. El modelo de embeddings y `faiss` se importan **dentro de funciones**
(imports diferidos), de modo que `import src.gold` no descarga el modelo ni
requiere que `sentence-transformers`/`faiss` estén instalados.

Ver `docs/PRD.md` §4 Gold.
"""

from __future__ import annotations

import hashlib
import logging
import sqlite3
from datetime import datetime, timezone
from typing import Optional, Sequence

import numpy as np

from src.config import DATA_DIR, FAISS_INDEX_PATH, get_connection

logger = logging.getLogger(__name__)

# Modelo y dimensionalidad del espacio de embeddings (§4 #2).
MODEL_NAME: str = "sentence-transformers/all-MiniLM-L6-v2"
EMBEDDING_DIM: int = 384

# Cache perezoso del modelo (se carga en la primera embebición, no al importar).
_MODEL = None


# --------------------------------------------------------------------------- #
# Imports diferidos (carga perezosa — nada de red ni deps pesadas al importar)
# --------------------------------------------------------------------------- #
def _get_model():
    """Carga (una vez) y devuelve el `SentenceTransformer`. Import diferido."""
    global _MODEL
    if _MODEL is None:
        from sentence_transformers import SentenceTransformer  # import diferido

        logger.info("Cargando modelo de embeddings %s ...", MODEL_NAME)
        _MODEL = SentenceTransformer(MODEL_NAME)
    return _MODEL


def _import_faiss():
    """Import diferido de `faiss` (no requerido para `import src.gold`)."""
    import faiss  # noqa: PLC0415  (import diferido intencional)

    return faiss


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _utc_now_iso() -> str:
    """Timestamp UTC ISO-8601 para la columna `updated_at`."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def text_hash(consolidated_text: str) -> str:
    """SHA-256 (hex) del texto consolidado — clave de idempotencia (§4 #3)."""
    return hashlib.sha256(consolidated_text.encode("utf-8")).hexdigest()


def build_document(
    title: Optional[str],
    text: Optional[str] = None,
    comment_texts: Optional[Sequence[str]] = None,
) -> str:
    """Compone el texto consolidado de una entidad (§4 #1).

    Documento = `título + text? + (textos de comentarios raíz, solo stories)`.
    Los campos ausentes/vacíos se omiten **sin** dejar separadores vacíos; las
    partes presentes se unen con un único espacio. Para jobs se llama sin
    `comment_texts` (no tienen comentarios en el scope).
    """
    parts: list[str] = []
    if title and title.strip():
        parts.append(title.strip())
    if text and text.strip():
        parts.append(text.strip())
    for comment in comment_texts or ():
        if comment and comment.strip():
            parts.append(comment.strip())
    return " ".join(parts)


def _embed_texts(texts: Sequence[str]) -> np.ndarray:
    """Embebe una lista de textos -> matriz `float32` (N, 384). Carga el modelo."""
    model = _get_model()
    vectors = model.encode(
        list(texts),
        convert_to_numpy=True,
        show_progress_bar=False,
    )
    return np.asarray(vectors, dtype="float32")


def reconstruct_vector(blob: bytes) -> np.ndarray:
    """Reconstruye el vector `float32` desde el BLOB de SQLite (§4 #3)."""
    return np.frombuffer(blob, dtype="float32")


# --------------------------------------------------------------------------- #
# Esquema (§4 #3) — creación idempotente
# --------------------------------------------------------------------------- #
def init_schema(conn: sqlite3.Connection) -> None:
    """Crea `gold_embeddings` si no existe (esquema exacto del §4 #3)."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS gold_embeddings (
            item_id           INTEGER PRIMARY KEY,
            entity_type       TEXT    NOT NULL,
            consolidated_text TEXT    NOT NULL,
            text_hash         TEXT    NOT NULL,
            embedding_vector  BLOB    NOT NULL,
            updated_at        TIMESTAMP NOT NULL
        )
        """
    )
    conn.commit()


# --------------------------------------------------------------------------- #
# Lectura de Silver -> documentos consolidados por entidad
# --------------------------------------------------------------------------- #
def _collect_documents(conn: sqlite3.Connection) -> list[tuple[int, str, str]]:
    """Devuelve `[(item_id, entity_type, consolidated_text), ...]`.

    Stories: título + text + textos de comentarios raíz (agrupados por
    `parent_story_id`). Jobs: título (+ text si existiera; el esquema Silver de
    jobs no tiene columna `text`, por lo que en la práctica es título).
    """
    # Mapa story_id -> [textos de comentarios raíz] (orden estable por id).
    comments_by_story: dict[int, list[str]] = {}
    for parent_story_id, ctext in conn.execute(
        "SELECT parent_story_id, text FROM silver_comments ORDER BY parent_story_id, id"
    ).fetchall():
        if parent_story_id is None:
            continue
        comments_by_story.setdefault(parent_story_id, []).append(ctext)

    documents: list[tuple[int, str, str]] = []

    # Stories (top/ask): título + text? + comentarios raíz.
    for item_id, title, story_text in conn.execute(
        "SELECT id, title, text FROM silver_stories ORDER BY id"
    ).fetchall():
        doc = build_document(title, story_text, comments_by_story.get(item_id))
        documents.append((item_id, "story", doc))

    # Jobs: título (+ text? — no existe columna text en silver_jobs).
    for item_id, title in conn.execute(
        "SELECT id, title FROM silver_jobs ORDER BY id"
    ).fetchall():
        doc = build_document(title)
        documents.append((item_id, "job", doc))

    return documents


# --------------------------------------------------------------------------- #
# Generación / actualización de embeddings (idempotencia por text_hash)
# --------------------------------------------------------------------------- #
def process_embeddings(conn: Optional[sqlite3.Connection] = None) -> dict:
    """Genera/actualiza los embeddings de Gold desde Silver (§4 #3).

    Para cada story/job construye el documento y su `text_hash`; compara contra
    lo persistido en `gold_embeddings`:
      * hash idéntico  -> **salta** la re-embebición (`vectores_sin_cambio`);
      * hash distinto  -> regenera y **actualiza in-place** (`vectores_actualizados`);
      * item_id nuevo  -> inserta (`vectores_nuevos`).
    El modelo se carga **solo** si hay textos que embeber (nuevos + actualizados);
    si todo está sin cambios, no se toca red ni modelo. UPSERT por `item_id`
    garantiza `vectores_nuevos = 0` en un reproceso *seeded*.

    `conn` opcional: si no se pasa, abre una vía `get_connection()` y la cierra.
    Devuelve un dict de métricas.
    """
    owns_conn = conn is None
    conn = conn or get_connection()
    try:
        init_schema(conn)

        # Estado persistido: item_id -> text_hash almacenado.
        stored_hashes: dict[int, str] = dict(
            conn.execute("SELECT item_id, text_hash FROM gold_embeddings").fetchall()
        )

        documents = _collect_documents(conn)

        # Decide qué embeber ANTES de cargar el modelo (idempotencia).
        to_embed: list[tuple[int, str, str, str]] = []  # (id, type, text, hash)
        sin_cambio = 0
        for item_id, entity_type, doc in documents:
            h = text_hash(doc)
            if stored_hashes.get(item_id) == h:
                sin_cambio += 1
                continue
            to_embed.append((item_id, entity_type, doc, h))

        nuevos = actualizados = 0
        if to_embed:
            vectors = _embed_texts([t[2] for t in to_embed])
            now = _utc_now_iso()
            for (item_id, entity_type, doc, h), vec in zip(to_embed, vectors):
                is_update = item_id in stored_hashes
                conn.execute(
                    """
                    INSERT INTO gold_embeddings
                        (item_id, entity_type, consolidated_text, text_hash,
                         embedding_vector, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(item_id) DO UPDATE SET
                        entity_type       = excluded.entity_type,
                        consolidated_text = excluded.consolidated_text,
                        text_hash         = excluded.text_hash,
                        embedding_vector  = excluded.embedding_vector,
                        updated_at        = excluded.updated_at
                    """,
                    (
                        item_id,
                        entity_type,
                        doc,
                        h,
                        np.asarray(vec, dtype="float32").tobytes(),
                        now,
                    ),
                )
                if is_update:
                    actualizados += 1
                else:
                    nuevos += 1
            conn.commit()

        metrics = {
            "documentos_procesados": len(documents),
            "vectores_nuevos": nuevos,
            "vectores_actualizados": actualizados,
            "vectores_sin_cambio": sin_cambio,
        }

        logger.info(
            "Gold: %d documentos | nuevos=%d actualizados=%d sin_cambio=%d",
            metrics["documentos_procesados"],
            nuevos,
            actualizados,
            sin_cambio,
        )
        return metrics
    finally:
        if owns_conn:
            conn.close()


# --------------------------------------------------------------------------- #
# Índice FAISS — reconstruible desde SQLite (§4 #4)
# --------------------------------------------------------------------------- #
def build_faiss_index(conn: Optional[sqlite3.Connection] = None):
    """Reconstruye el índice FAISS **desde cero** leyendo los BLOBs de SQLite.

    Lee todos los `embedding_vector` de `gold_embeddings`, los reconstruye a
    `float32`, los **L2-normaliza** (`faiss.normalize_L2`) y los indexa en un
    `IndexIDMap(IndexFlatIP(384))` mapeando el `item_id` nativo como id de FAISS.
    Persiste el índice en `FAISS_INDEX_PATH`. SQLite es la fuente de verdad, así
    que índice y BD nunca divergen. Devuelve el índice construido.
    """
    faiss = _import_faiss()
    owns_conn = conn is None
    conn = conn or get_connection()
    try:
        init_schema(conn)
        rows = conn.execute(
            "SELECT item_id, embedding_vector FROM gold_embeddings ORDER BY item_id"
        ).fetchall()

        index = faiss.IndexIDMap(faiss.IndexFlatIP(EMBEDDING_DIM))
        if rows:
            ids = np.array([r[0] for r in rows], dtype="int64")
            vectors = np.vstack(
                [reconstruct_vector(r[1]) for r in rows]
            ).astype("float32")
            faiss.normalize_L2(vectors)  # coseno vía producto interno
            index.add_with_ids(vectors, ids)

        DATA_DIR.mkdir(parents=True, exist_ok=True)
        faiss.write_index(index, str(FAISS_INDEX_PATH))
        logger.info(
            "FAISS: índice reconstruido con %d vectores -> %s",
            index.ntotal,
            FAISS_INDEX_PATH,
        )
        return index
    finally:
        if owns_conn:
            conn.close()


def load_faiss_index():
    """Carga el índice FAISS persistido en `FAISS_INDEX_PATH`.

    Lanza `FileNotFoundError` si no existe (llama antes a `build_faiss_index`).
    """
    faiss = _import_faiss()
    if not FAISS_INDEX_PATH.exists():
        raise FileNotFoundError(
            f"No existe el índice FAISS en {FAISS_INDEX_PATH}. "
            "Ejecuta build_faiss_index() primero."
        )
    return faiss.read_index(str(FAISS_INDEX_PATH))
