"""Capa Silver del pipeline Medallón (Hacker News) — calidad, tipado e idempotencia.

Lee los payloads crudos de `bronze_raw_payloads` para un `batch_id`, los valida
con **Pydantic v2** y, si son válidos, aplica un **UPSERT real**
(`INSERT ... ON CONFLICT(id) DO UPDATE SET ...`) sobre la tabla Silver que
corresponde, usando la clave natural `id`. Los registros que fallan la
validación (o la FK) se desplazan a `silver_quarantine` con su `error_reason`.

Decisiones de diseño (§4 Silver):
  * Se usa `ON CONFLICT DO UPDATE` (no `INSERT OR REPLACE`): el UPSERT preserva
    la fila y no dispara borrados en cascada por FK ni resetea columnas DEFAULT.
  * **Orden de carga:** stories (y jobs) antes que comments, porque
    `silver_comments.parent_story_id` es FK a `silver_stories(id)` y las FK están
    activas (`PRAGMA foreign_keys = ON`, vía `get_connection()`).
  * **Idempotencia (§2.2):** `filas_nuevas` se mide como *net-new* comparando
    `COUNT(*)` antes/después por tabla — NO con `changes()` (que cuenta también
    los UPDATE). En un reproceso *seeded* el UPSERT actualiza sin insertar →
    `filas_nuevas = 0`.
  * **Umbral de cuarentena (§4 #3):** `tasa_cuarentena = cuarentena / procesados`;
    si `> 20 %` se registra un log ERROR y se eleva `QuarantineThresholdExceeded`
    (que, sin capturar, termina el proceso con código de salida distinto de cero).
    Los ítems `null` de la API no llegan a Bronze, así que nunca cuentan como
    cuarentena.

El módulo importa sin red (solo stdlib + pydantic + `src.config`).

Ver `docs/PRD.md` §4 Silver y §2.2.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from datetime import datetime, timezone
from typing import Literal, Optional

from pydantic import BaseModel, ValidationError

from src.config import get_connection

logger = logging.getLogger(__name__)

# Umbral duro de calidad (§4 #3): por encima, el lote se considera degradado.
QUARANTINE_THRESHOLD: float = 0.20

# Endpoints de Bronze -> categoría de origen de la story (columna source_category).
_STORY_ENDPOINT_CATEGORY: dict[str, str] = {
    "topstories": "top",
    "askstories": "ask",
}
_JOB_ENDPOINT: str = "jobstories"
_COMMENT_ENDPOINT: str = "item_comment"


class QuarantineThresholdExceeded(RuntimeError):
    """Se eleva cuando `tasa_cuarentena > QUARANTINE_THRESHOLD` (§4 #3).

    Lleva las métricas del lote en `.metrics` para inspección/auditoría. Sin
    capturar, propaga fuera del proceso → exit code distinto de cero.
    """

    def __init__(self, metrics: dict) -> None:
        self.metrics = metrics
        super().__init__(
            f"tasa_cuarentena={metrics['tasa_cuarentena']:.2%} > "
            f"{QUARANTINE_THRESHOLD:.0%} en batch {metrics['batch_id']!r}: "
            f"{metrics['registros_cuarentena']}/{metrics['registros_procesados']} "
            f"registros en cuarentena"
        )


# --------------------------------------------------------------------------- #
# Contratos de calidad — Modelos Pydantic v2 (§4 #1)
# --------------------------------------------------------------------------- #
class StoryModel(BaseModel):
    """Historia (`top`/`ask`). Requeridos: id, by, title, type=story."""

    id: int
    by: str
    title: str
    type: Literal["story"]
    # Opcionales (§4 #1 + columnas de tabla):
    text: Optional[str] = None
    url: Optional[str] = None
    score: int = 0  # DEFAULT 0 en la tabla; missing -> 0
    time: Optional[int] = None
    descendants: Optional[int] = None
    kids: Optional[list[int]] = None


class JobModel(BaseModel):
    """Oferta de empleo. Requeridos: id, by, title, type=job."""

    id: int
    by: str
    title: str
    type: Literal["job"]
    # Opcionales:
    url: Optional[str] = None
    time: Optional[int] = None


class CommentModel(BaseModel):
    """Comentario raíz. Requeridos: id, by, text, parent, type=comment."""

    id: int
    by: str
    text: str
    parent: int
    type: Literal["comment"]
    # Opcional:
    time: Optional[int] = None


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _utc_now_iso() -> str:
    """Timestamp UTC ISO-8601 para columnas `processed_at`/`quarantined_at`."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _table_count(conn: sqlite3.Connection, table: str) -> int:
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


# --------------------------------------------------------------------------- #
# Esquema (§4 #2) — creación idempotente
# --------------------------------------------------------------------------- #
def init_schema(conn: sqlite3.Connection) -> None:
    """Crea las 4 tablas Silver si no existen (esquemas exactos del §4 #2)."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS silver_stories (
            id              INTEGER PRIMARY KEY,
            "by"            TEXT    NOT NULL,
            title           TEXT    NOT NULL,
            text            TEXT,
            url             TEXT,
            score           INTEGER DEFAULT 0,
            time            INTEGER,
            descendants     INTEGER,
            source_category TEXT,
            source_batch_id TEXT,
            processed_at    TIMESTAMP NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS silver_jobs (
            id              INTEGER PRIMARY KEY,
            "by"            TEXT    NOT NULL,
            title           TEXT    NOT NULL,
            url             TEXT,
            time            INTEGER,
            source_batch_id TEXT,
            processed_at    TIMESTAMP NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS silver_comments (
            id              INTEGER PRIMARY KEY,
            parent_story_id INTEGER,
            "by"            TEXT    NOT NULL,
            text            TEXT    NOT NULL,
            time            INTEGER,
            source_batch_id TEXT,
            processed_at    TIMESTAMP NOT NULL,
            FOREIGN KEY (parent_story_id) REFERENCES silver_stories(id)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS silver_quarantine (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            raw_item_id     INTEGER,
            source_endpoint TEXT,
            error_reason    TEXT,
            failed_payload  TEXT,
            quarantined_at  TIMESTAMP NOT NULL
        )
        """
    )
    conn.commit()


# --------------------------------------------------------------------------- #
# UPSERT real por clave natural `id` (§4 #2 nota de diseño)
# --------------------------------------------------------------------------- #
def _upsert_story(
    conn: sqlite3.Connection, m: StoryModel, source_category: str, batch_id: str
) -> None:
    conn.execute(
        """
        INSERT INTO silver_stories
            (id, "by", title, text, url, score, time, descendants,
             source_category, source_batch_id, processed_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            "by"            = excluded."by",
            title           = excluded.title,
            text            = excluded.text,
            url             = excluded.url,
            score           = excluded.score,
            time            = excluded.time,
            descendants     = excluded.descendants,
            source_category = excluded.source_category,
            source_batch_id = excluded.source_batch_id,
            processed_at    = excluded.processed_at
        """,
        (
            m.id, m.by, m.title, m.text, m.url, m.score, m.time, m.descendants,
            source_category, batch_id, _utc_now_iso(),
        ),
    )


def _upsert_job(conn: sqlite3.Connection, m: JobModel, batch_id: str) -> None:
    conn.execute(
        """
        INSERT INTO silver_jobs
            (id, "by", title, url, time, source_batch_id, processed_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            "by"            = excluded."by",
            title           = excluded.title,
            url             = excluded.url,
            time            = excluded.time,
            source_batch_id = excluded.source_batch_id,
            processed_at    = excluded.processed_at
        """,
        (m.id, m.by, m.title, m.url, m.time, batch_id, _utc_now_iso()),
    )


def _upsert_comment(conn: sqlite3.Connection, m: CommentModel, batch_id: str) -> None:
    # Solo se ingieren comentarios raíz: `parent` apunta a la story de origen,
    # por lo que parent_story_id = parent (§4 #2, "Orden de carga y FK").
    conn.execute(
        """
        INSERT INTO silver_comments
            (id, parent_story_id, "by", text, time, source_batch_id, processed_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            parent_story_id = excluded.parent_story_id,
            "by"            = excluded."by",
            text            = excluded.text,
            time            = excluded.time,
            source_batch_id = excluded.source_batch_id,
            processed_at    = excluded.processed_at
        """,
        (m.id, m.parent, m.by, m.text, m.time, batch_id, _utc_now_iso()),
    )


def _quarantine(
    conn: sqlite3.Connection,
    raw_item_id: Optional[int],
    source_endpoint: str,
    error_reason: str,
    failed_payload: str,
) -> None:
    conn.execute(
        """
        INSERT INTO silver_quarantine
            (raw_item_id, source_endpoint, error_reason, failed_payload, quarantined_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (raw_item_id, source_endpoint, error_reason, failed_payload, _utc_now_iso()),
    )


# --------------------------------------------------------------------------- #
# Procesamiento de un lote Bronze -> Silver
# --------------------------------------------------------------------------- #
def process_batch(
    batch_id: str, conn: Optional[sqlite3.Connection] = None
) -> dict:
    """Valida e ingiere a Silver todos los ítems detalle de Bronze de `batch_id`.

    Lee `bronze_raw_payloads` filtrando la semilla (`raw_item_id IS NULL`).
    Rutea por `source_endpoint`: `topstories`/`askstories` -> StoryModel
    (source_category `top`/`ask`), `jobstories` -> JobModel, `item_comment` ->
    CommentModel. Carga stories/jobs antes que comments (FK). Registros inválidos
    (ValidationError) o con FK rota -> `silver_quarantine`.

    `filas_nuevas` se mide net-new (COUNT antes/después) por tabla → soporta el
    criterio de idempotencia (§2.2): un reproceso UPSERTa sin insertar (=0).

    Si `tasa_cuarentena > 20 %`, hace commit de lo procesado, loguea ERROR y
    eleva `QuarantineThresholdExceeded` (exit ≠ 0 sin captura).

    `conn` opcional: si no se pasa, abre una vía `get_connection()` y la cierra.
    Devuelve un dict de métricas.
    """
    owns_conn = conn is None
    conn = conn or get_connection()
    try:
        init_schema(conn)

        rows = conn.execute(
            """
            SELECT source_endpoint, raw_item_id, payload_json
            FROM bronze_raw_payloads
            WHERE batch_id = ? AND raw_item_id IS NOT NULL
            ORDER BY id
            """,
            (batch_id,),
        ).fetchall()

        before = {
            "silver_stories": _table_count(conn, "silver_stories"),
            "silver_jobs": _table_count(conn, "silver_jobs"),
            "silver_comments": _table_count(conn, "silver_comments"),
        }

        # Rutea antes de escribir para garantizar el orden stories/jobs -> comments.
        story_rows, job_rows, comment_rows, unknown_rows = [], [], [], []
        for endpoint, raw_item_id, payload_json in rows:
            if endpoint in _STORY_ENDPOINT_CATEGORY:
                story_rows.append((endpoint, raw_item_id, payload_json))
            elif endpoint == _JOB_ENDPOINT:
                job_rows.append((endpoint, raw_item_id, payload_json))
            elif endpoint == _COMMENT_ENDPOINT:
                comment_rows.append((endpoint, raw_item_id, payload_json))
            else:
                unknown_rows.append((endpoint, raw_item_id, payload_json))

        quarantined = 0

        # --- Pase 1: stories -------------------------------------------------
        for endpoint, raw_item_id, payload_json in story_rows:
            try:
                model = StoryModel.model_validate(json.loads(payload_json))
            except (ValidationError, ValueError) as exc:
                _quarantine(conn, raw_item_id, endpoint, str(exc), payload_json)
                quarantined += 1
                continue
            _upsert_story(conn, model, _STORY_ENDPOINT_CATEGORY[endpoint], batch_id)

        # --- Pase 2: jobs ----------------------------------------------------
        for endpoint, raw_item_id, payload_json in job_rows:
            try:
                model = JobModel.model_validate(json.loads(payload_json))
            except (ValidationError, ValueError) as exc:
                _quarantine(conn, raw_item_id, endpoint, str(exc), payload_json)
                quarantined += 1
                continue
            _upsert_job(conn, model, batch_id)

        # --- Pase 3: comments (después de stories, por la FK) ----------------
        for endpoint, raw_item_id, payload_json in comment_rows:
            try:
                model = CommentModel.model_validate(json.loads(payload_json))
            except (ValidationError, ValueError) as exc:
                _quarantine(conn, raw_item_id, endpoint, str(exc), payload_json)
                quarantined += 1
                continue
            try:
                _upsert_comment(conn, model, batch_id)
            except sqlite3.IntegrityError as exc:
                # FK rota: el parent no existe en silver_stories -> cuarentena.
                _quarantine(
                    conn, raw_item_id, endpoint,
                    f"FOREIGN KEY: {exc}", payload_json,
                )
                quarantined += 1

        # --- Endpoints desconocidos -> cuarentena ----------------------------
        for endpoint, raw_item_id, payload_json in unknown_rows:
            _quarantine(
                conn, raw_item_id, endpoint,
                f"source_endpoint desconocido: {endpoint!r}", payload_json,
            )
            quarantined += 1

        after = {
            "silver_stories": _table_count(conn, "silver_stories"),
            "silver_jobs": _table_count(conn, "silver_jobs"),
            "silver_comments": _table_count(conn, "silver_comments"),
        }

        filas_nuevas = {t: after[t] - before[t] for t in before}
        procesados = len(rows)
        tasa = (quarantined / procesados) if procesados else 0.0

        metrics = {
            "batch_id": batch_id,
            "registros_procesados": procesados,
            "filas_nuevas": filas_nuevas,
            "filas_nuevas_total": sum(filas_nuevas.values()),
            "registros_cuarentena": quarantined,
            "tasa_cuarentena": tasa,
            "umbral_excedido": tasa > QUARANTINE_THRESHOLD,
        }

        # Commit de lo procesado (valid + cuarentena) para auditabilidad, aun si
        # se excede el umbral.
        conn.commit()

        logger.info(
            "Silver %s: %d procesados | nuevas stories=%d jobs=%d comments=%d "
            "(total=%d) | cuarentena=%d (tasa=%.2f%%)",
            batch_id, procesados,
            filas_nuevas["silver_stories"], filas_nuevas["silver_jobs"],
            filas_nuevas["silver_comments"], metrics["filas_nuevas_total"],
            quarantined, tasa * 100,
        )

        if tasa > QUARANTINE_THRESHOLD:
            logger.error(
                "FALLO DE CALIDAD en batch %s: tasa_cuarentena=%.2f%% > %.0f%% "
                "-> no se propaga a Gold",
                batch_id, tasa * 100, QUARANTINE_THRESHOLD * 100,
            )
            raise QuarantineThresholdExceeded(metrics)

        return metrics
    finally:
        if owns_conn:
            conn.close()
