"""Fixtures compartidas para la suite del pipeline Medallón (Hacker News).

Todas las pruebas son **independientes de la API**: usan payloads HN mockeados
(cargados desde `tests/fixtures/*.json`) e insertados directamente en Bronze/Silver
sobre una **base SQLite temporal por test** (nunca `data/medallion.db`).

Convenciones:
  * `db_path`  -> ruta a un SQLite temporal aislado por test (`tmp_path`).
  * `conn`     -> conexión abierta con `get_connection(db_path)` (FK activas,
                  `PRAGMA foreign_keys = ON`) y con los esquemas Bronze/Silver/Gold
                  ya creados. Se cierra al terminar el test.
  * `payloads` -> dict {nombre_fixture: payload_dict} con los JSON de ejemplo.
  * `seed_bronze` -> callable para poblar `bronze_raw_payloads` con ítems detalle.
  * `mock_embedder` -> parcha el modelo de embeddings de Gold por un encoder
                  determinista de 384 dims (sin descargar nada, sin red).
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np
import pytest

# Asegura que la raíz del repo esté en sys.path para `import src...`.
_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from src import bronze, gold, silver  # noqa: E402
from src.config import get_connection  # noqa: E402

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"


# --------------------------------------------------------------------------- #
# Payloads mockeados
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="session")
def payloads() -> dict[str, dict]:
    """Carga todos los JSON de `tests/fixtures/` en un dict por nombre (stem)."""
    out: dict[str, dict] = {}
    for path in sorted(FIXTURES_DIR.glob("*.json")):
        out[path.stem] = json.loads(path.read_text(encoding="utf-8"))
    return out


# --------------------------------------------------------------------------- #
# Base de datos temporal por test (nunca data/medallion.db)
# --------------------------------------------------------------------------- #
@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    """Ruta a un SQLite temporal aislado por test."""
    return tmp_path / "medallion_test.db"


@pytest.fixture
def conn(db_path: Path) -> sqlite3.Connection:
    """Conexión al SQLite temporal con FK activas y esquemas creados."""
    connection = get_connection(db_path)
    # Verificación explícita: las FK deben estar habilitadas (§2.2).
    assert connection.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    bronze.init_schema(connection)
    silver.init_schema(connection)
    gold.init_schema(connection)
    try:
        yield connection
    finally:
        connection.close()


# --------------------------------------------------------------------------- #
# Helper: poblar Bronze con ítems detalle (raw_item_id NOT NULL)
# --------------------------------------------------------------------------- #
@pytest.fixture
def seed_bronze(conn: sqlite3.Connection):
    """Devuelve un callable para insertar ítems detalle en `bronze_raw_payloads`.

    Firma: `seed_bronze(batch_id, items)` donde `items` es una lista de
    `(source_endpoint, payload_dict)`. `raw_item_id` se toma de `payload["id"]`
    (o None si falta). Solo inserta ítems detalle — las pruebas no necesitan la
    fila-semilla (raw_item_id IS NULL).
    """

    def _seed(batch_id: str, items):
        for endpoint, payload in items:
            conn.execute(
                """
                INSERT INTO bronze_raw_payloads
                    (batch_id, source_endpoint, raw_item_id, payload_json, ingested_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    batch_id,
                    endpoint,
                    payload.get("id"),
                    json.dumps(payload, ensure_ascii=False),
                    "2026-08-01T00:00:00+00:00",
                ),
            )
        conn.commit()

    return _seed


# --------------------------------------------------------------------------- #
# Mock del modelo de embeddings (determinista, 384 dims, sin red)
# --------------------------------------------------------------------------- #
class _FakeSentenceTransformer:
    """Encoder determinista: mismo texto -> mismo vector float32 de 384 dims.

    No descarga nada ni requiere red; deriva el vector de un RNG sembrado por el
    hash del texto, de modo que textos distintos dan vectores distintos.
    """

    def encode(self, texts, convert_to_numpy=True, show_progress_bar=False):
        vectors = []
        for text in texts:
            seed = int(hashlib.sha256(text.encode("utf-8")).hexdigest()[:8], 16)
            rng = np.random.default_rng(seed)
            vectors.append(rng.standard_normal(gold.EMBEDDING_DIM).astype("float32"))
        return np.asarray(vectors, dtype="float32")


@pytest.fixture
def mock_embedder(monkeypatch):
    """Parcha `gold._get_model` por el encoder falso y limpia el cache del modelo."""
    fake = _FakeSentenceTransformer()
    monkeypatch.setattr(gold, "_MODEL", None)
    monkeypatch.setattr(gold, "_get_model", lambda: fake)
    return fake


@pytest.fixture
def gold_tmp_paths(tmp_path, monkeypatch):
    """Redirige las rutas de FAISS/DATA de Gold a tmp (no toca data/ de prod)."""
    monkeypatch.setattr(gold, "DATA_DIR", tmp_path)
    monkeypatch.setattr(gold, "FAISS_INDEX_PATH", tmp_path / "faiss.index")
    return tmp_path
