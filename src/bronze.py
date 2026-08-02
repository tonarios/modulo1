"""Capa Bronze del pipeline Medallón (Hacker News) — ingesta cruda append-only.

Guarda cada payload JSON intacto tal como llega de la API en la tabla
`bronze_raw_payloads`, agregando metadatos de auditabilidad (§4 Bronze).

Estrategia (§2.2, §4):
  * **Append-only**: cada ingesta escribe bajo un `batch_id` propio y solo
    añade filas; distintos `batch_id` pueden apuntar a los mismos `raw_item_id`.
    Bronze **no** se somete al criterio de idempotencia.
  * **Semilla reproducible**: las listas de IDs de la llamada inicial
    (`topstories`/`askstories`/`jobstories`, recortadas a `TOP_N_STORIES`) se
    persisten como payloads propios (una fila por lista, con `raw_item_id`
    NULL y el JSON del arreglo de IDs). La re-ingesta *seeded* relee esa
    semilla para **fijar el universo de ítems** sin volver a pedir las listas.
  * **Cascada**: por cada ID de la semilla se baja el detalle `item/{id}`;
    para stories/asks se bajan además los primeros `ROOT_COMMENTS` comentarios
    raíz (`kids`). Ítems que la API devuelve como `null` se descartan sin
    abortar el lote.

Los items detalle se guardan bajo el `source_endpoint` de su lista de origen
(`topstories`/`askstories`/`jobstories`); los comentarios bajo `item_comment`.
La semilla de una lista se distingue de sus items detalle por `raw_item_id IS
NULL`.

Ver `docs/PRD.md` §2.1, §2.2 y §4 Bronze.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import uuid
from datetime import datetime, timezone
from typing import Optional

from src.config import (
    ROOT_COMMENTS,
    STORY_LIST_ENDPOINTS,
    TOP_N_STORIES,
    get_connection,
    item_url,
)
from src.http_client import get_json

logger = logging.getLogger(__name__)

# Endpoint fuente con el que se etiquetan los comentarios raíz (§4 tabla).
COMMENT_ENDPOINT: str = "item_comment"

# Listas cuyos items detalle sí llevan cascada de comentarios (§2.1 #4):
# topstories y askstories tienen comentarios; jobstories (jobs) no.
_LISTS_WITH_COMMENTS: frozenset[str] = frozenset({"topstories", "askstories"})


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def generate_batch_id() -> str:
    """Genera un `batch_id` único basado en timestamp UTC + sufijo aleatorio.

    Formato: `batch_YYYYMMDD_HHMMSS_<hex8>` (ej. `batch_20260721_120000_a1b2c3d4`),
    legible y ordenable, con sufijo UUID para evitar colisiones dentro del
    mismo segundo.
    """
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    return f"batch_{ts}_{uuid.uuid4().hex[:8]}"


def _utc_now_iso() -> str:
    """Timestamp UTC ISO-8601 (segundos) para la columna `ingested_at`."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# --------------------------------------------------------------------------- #
# Esquema
# --------------------------------------------------------------------------- #
def init_schema(conn: sqlite3.Connection) -> None:
    """Crea `bronze_raw_payloads` si no existe (idempotente, §4 esquema).

    Columnas: id (PK autoincrement), batch_id, source_endpoint, raw_item_id,
    payload_json, ingested_at (UTC).
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze_raw_payloads (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_id        TEXT    NOT NULL,
            source_endpoint TEXT    NOT NULL,
            raw_item_id     INTEGER,
            payload_json    TEXT    NOT NULL,
            ingested_at     TIMESTAMP NOT NULL
        )
        """
    )
    # Índices de apoyo para relectura de semilla y auditoría por lote.
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_bronze_batch "
        "ON bronze_raw_payloads (batch_id, source_endpoint)"
    )
    conn.commit()


# --------------------------------------------------------------------------- #
# Escritura cruda (append-only)
# --------------------------------------------------------------------------- #
def _insert_payload(
    conn: sqlite3.Connection,
    batch_id: str,
    source_endpoint: str,
    raw_item_id: Optional[int],
    payload: object,
) -> None:
    """Inserta una fila cruda. `payload` se serializa a JSON string."""
    conn.execute(
        """
        INSERT INTO bronze_raw_payloads
            (batch_id, source_endpoint, raw_item_id, payload_json, ingested_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            batch_id,
            source_endpoint,
            raw_item_id,
            json.dumps(payload, ensure_ascii=False),
            _utc_now_iso(),
        ),
    )


# --------------------------------------------------------------------------- #
# Cascada de detalle (comparte ingest y reingest_seed)
# --------------------------------------------------------------------------- #
def _cascade_ids(
    conn: sqlite3.Connection,
    batch_id: str,
    endpoint: str,
    ids: list[int],
    stats: dict[str, int],
) -> None:
    """Baja y persiste el detalle de cada `item/{id}` y sus comentarios raíz.

    Re-llama la API en vivo (`get_json`) por cada ID. Detalles/comentarios
    `null` (borrados/inexistentes) se descartan sin abortar el lote. Los
    comentarios solo se bajan para listas en `_LISTS_WITH_COMMENTS` (§2.1 #4).
    Actualiza `stats` in-place.
    """
    fetch_comments = endpoint in _LISTS_WITH_COMMENTS

    for item_id in ids:
        detail = get_json(item_url(item_id))
        if detail is None:  # ítem borrado/inexistente -> descartar sin abortar
            stats["nulls_discarded"] += 1
            continue

        _insert_payload(conn, batch_id, endpoint, item_id, detail)
        stats["items"] += 1

        if not fetch_comments:
            continue

        kids = detail.get("kids") if isinstance(detail, dict) else None
        if not kids:
            continue

        for comment_id in kids[:ROOT_COMMENTS]:
            comment = get_json(item_url(comment_id))
            if comment is None:
                stats["nulls_discarded"] += 1
                continue
            _insert_payload(conn, batch_id, COMMENT_ENDPOINT, comment_id, comment)
            stats["comments"] += 1


# --------------------------------------------------------------------------- #
# Relectura de semilla
# --------------------------------------------------------------------------- #
def read_seed(conn: sqlite3.Connection, source_batch_id: str) -> dict[str, list[int]]:
    """Relee la semilla de IDs persistida por un lote previo.

    Devuelve `{endpoint: [ids...]}` para cada lista (`topstories`/`askstories`/
    `jobstories`) presente en `source_batch_id`. La semilla se distingue de los
    items detalle por `raw_item_id IS NULL`.

    Eleva `ValueError` si no hay semilla registrada para ese `batch_id`.
    """
    seed: dict[str, list[int]] = {}
    for endpoint in STORY_LIST_ENDPOINTS:
        row = conn.execute(
            """
            SELECT payload_json FROM bronze_raw_payloads
            WHERE batch_id = ? AND source_endpoint = ? AND raw_item_id IS NULL
            ORDER BY id DESC LIMIT 1
            """,
            (source_batch_id, endpoint),
        ).fetchone()
        if row is not None:
            seed[endpoint] = list(json.loads(row[0]))

    if not seed:
        raise ValueError(
            f"No hay semilla de IDs registrada en Bronze para batch_id="
            f"{source_batch_id!r}; ¿ejecutaste ingest() primero?"
        )
    return seed


# --------------------------------------------------------------------------- #
# Ingesta inicial
# --------------------------------------------------------------------------- #
def ingest(batch_id: str, conn: Optional[sqlite3.Connection] = None) -> dict[str, int]:
    """Ingesta cruda inicial bajo `batch_id` (append-only, §4 Bronze).

    Flujo:
      1. Llama las listas `topstories`/`askstories`/`jobstories` y toma las
         primeras `TOP_N_STORIES` de cada una.
      2. Persiste cada lista recortada como **semilla** (fila con `raw_item_id`
         NULL, payload = arreglo JSON de IDs) para relectura reproducible.
      3. Cascada: baja el detalle de cada ítem y (para top/ask) sus primeros
         `ROOT_COMMENTS` comentarios raíz; todo crudo bajo `batch_id`.

    `conn` opcional: si no se pasa, abre una vía `get_connection()` y la cierra.
    Devuelve estadísticas del lote.
    """
    owns_conn = conn is None
    conn = conn or get_connection()
    stats = {"seed_lists": 0, "items": 0, "comments": 0, "nulls_discarded": 0}
    try:
        init_schema(conn)

        for endpoint, url in STORY_LIST_ENDPOINTS.items():
            raw_ids = get_json(url) or []
            ids = list(raw_ids)[:TOP_N_STORIES]

            # (2) Persistir la semilla de IDs tal como llegó (recortada).
            _insert_payload(conn, batch_id, endpoint, None, ids)
            stats["seed_lists"] += 1

            # (3) Cascada de detalle + comentarios.
            _cascade_ids(conn, batch_id, endpoint, ids, stats)

        conn.commit()
        logger.info(
            "Bronze ingest %s: %d items, %d comentarios, %d semillas, "
            "%d nulls descartados",
            batch_id, stats["items"], stats["comments"],
            stats["seed_lists"], stats["nulls_discarded"],
        )
        return stats
    finally:
        if owns_conn:
            conn.close()


# --------------------------------------------------------------------------- #
# Re-ingesta seeded (§2.2 Reproducibilidad)
# --------------------------------------------------------------------------- #
def reingest_seed(
    source_batch_id: str,
    new_batch_id: Optional[str] = None,
    conn: Optional[sqlite3.Connection] = None,
) -> dict[str, int]:
    """Re-ingesta *seeded*: reusa la semilla de IDs de `source_batch_id`.

    NO vuelve a pedir las listas top/ask/job: relee la semilla persistida por
    `source_batch_id` (mismo universo de IDs) y **re-llama la API en vivo** para
    el detalle de esos mismos IDs y sus comentarios, escribiendo un `batch_id`
    NUEVO (`new_batch_id`). Mismos `raw_item_id`, `batch_id` nuevo → Bronze
    crece por diseño (append-only), sin someterse a idempotencia (§4).

    La semilla se re-persiste bajo `new_batch_id` para que el lote sea
    auto-contenido y encadenable por futuras re-ingestas.

    `new_batch_id` opcional: si no se pasa, se genera con `generate_batch_id()`.
    Devuelve estadísticas del lote (conteos de items/comentarios/nulls).
    """
    new_batch_id = new_batch_id or generate_batch_id()
    owns_conn = conn is None
    conn = conn or get_connection()
    stats = {"seed_lists": 0, "items": 0, "comments": 0, "nulls_discarded": 0}
    try:
        init_schema(conn)

        # Relee la semilla del lote origen (no re-pide las listas).
        seed = read_seed(conn, source_batch_id)

        for endpoint, ids in seed.items():
            # Re-persiste la semilla bajo el nuevo batch (auto-contención).
            _insert_payload(conn, new_batch_id, endpoint, None, ids)
            stats["seed_lists"] += 1

            # Cascada en vivo sobre el mismo universo de IDs.
            _cascade_ids(conn, new_batch_id, endpoint, ids, stats)

        conn.commit()
        logger.info(
            "Bronze reingest_seed %s -> %s: %d items, %d comentarios, "
            "%d nulls descartados",
            source_batch_id, new_batch_id, stats["items"],
            stats["comments"], stats["nulls_discarded"],
        )
        return stats
    finally:
        if owns_conn:
            conn.close()
