"""Pruebas de la capa Gold (§6 #3, #4) — sin API, modelo de embeddings mockeado.

  * §6 #3: `np.frombuffer(blob, dtype='float32')` recupera el vector desde
           `gold_embeddings`; el índice FAISS reconstruido desde SQLite devuelve
           los mismos `item_id`.
  * §6 #4: reproceso con `text_hash` idéntico -> `vectores_nuevos = 0` y no
           re-embebe; con hash distinto -> actualiza in-place (no agrega fila,
           `COUNT(*)` estable), y `vectores_nuevos = 0` en ambos casos.

El modelo `sentence-transformers` se mockea (fixture `mock_embedder`) por un
encoder determinista de 384 dims: ninguna prueba descarga nada ni usa red. FAISS
se usa de verdad si está instalado; si no, esas aserciones se omiten con
`pytest.importorskip`.
"""

from __future__ import annotations

import numpy as np

from src import gold, silver


def _count(conn, table):
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def _seed_silver_corpus(conn, payloads, seed_bronze):
    """Puebla silver_stories/jobs/comments vía Bronze->Silver (sin modelo)."""
    seed_bronze(
        "batch_001",
        [
            ("topstories", payloads["valid_story"]),      # id 101 (story)
            ("askstories", payloads["valid_ask_story"]),  # id 102 (story)
            ("jobstories", payloads["valid_job"]),        # id 201 (job)
            ("item_comment", payloads["valid_comment"]),  # id 1001, parent 101
        ],
    )
    silver.process_batch("batch_001", conn=conn)


# --------------------------------------------------------------------------- #
# §6 #3 — Reconstrucción de embeddings + IDs desde FAISS reconstruido
# --------------------------------------------------------------------------- #
def test_blob_roundtrip_and_faiss_ids(
    conn, payloads, seed_bronze, mock_embedder, gold_tmp_paths
):
    _seed_silver_corpus(conn, payloads, seed_bronze)

    metrics = gold.process_embeddings(conn=conn)
    # 2 stories + 1 job = 3 entidades vectorizadas.
    assert metrics["vectores_nuevos"] == 3
    assert _count(conn, "gold_embeddings") == 3

    rows = conn.execute(
        "SELECT item_id, embedding_vector FROM gold_embeddings ORDER BY item_id"
    ).fetchall()
    item_ids = [r[0] for r in rows]
    assert item_ids == [101, 102, 201]

    # np.frombuffer recupera un vector float32 de 384 dims por ítem.
    for _item_id, blob in rows:
        vec = np.frombuffer(blob, dtype="float32")
        assert vec.dtype == np.float32
        assert vec.shape == (gold.EMBEDDING_DIM,)
        # Igual a la reconstrucción del propio módulo.
        assert np.array_equal(vec, gold.reconstruct_vector(blob))

    # --- FAISS de verdad si está instalado; si no, se omite esta parte. ------
    faiss = __import__("pytest").importorskip("faiss")

    index = gold.build_faiss_index(conn=conn)
    assert index.ntotal == 3

    # El índice reconstruido desde SQLite devuelve los mismos item_id.
    vectors = np.vstack(
        [gold.reconstruct_vector(blob) for _id, blob in rows]
    ).astype("float32")
    faiss.normalize_L2(vectors)
    _scores, ids = index.search(vectors, 1)
    returned_ids = [int(i[0]) for i in ids]
    assert returned_ids == item_ids  # cada vector recupera su propio item_id
    assert set(returned_ids) == set(item_ids)


# --------------------------------------------------------------------------- #
# §6 #4 — Idempotencia por text_hash: salto vs. actualización in-place
# --------------------------------------------------------------------------- #
def test_hash_idempotency_skip_and_inplace_update(
    conn, payloads, seed_bronze, mock_embedder
):
    _seed_silver_corpus(conn, payloads, seed_bronze)

    # 1ª corrida: todo nuevo.
    m1 = gold.process_embeddings(conn=conn)
    assert m1["vectores_nuevos"] == 3
    assert _count(conn, "gold_embeddings") == 3

    # 2ª corrida sin cambios: text_hash idéntico -> se salta, nada nuevo.
    m2 = gold.process_embeddings(conn=conn)
    assert m2["vectores_nuevos"] == 0
    assert m2["vectores_actualizados"] == 0
    assert m2["vectores_sin_cambio"] == 3
    assert _count(conn, "gold_embeddings") == 3  # COUNT estable

    # Captura estado del ítem 101 antes de mutar su texto.
    before = conn.execute(
        "SELECT text_hash, embedding_vector FROM gold_embeddings WHERE item_id = 101"
    ).fetchone()

    # Muta el texto consolidado del ítem 101 (contenido volátil de HN).
    conn.execute(
        "UPDATE silver_stories SET title = ? WHERE id = 101",
        ("Show HN: a totally different headline about rust and databases",),
    )
    conn.commit()

    # 3ª corrida: hash distinto SOLO para 101 -> actualiza in-place, no agrega fila.
    m3 = gold.process_embeddings(conn=conn)
    assert m3["vectores_nuevos"] == 0          # sin item_id nuevos
    assert m3["vectores_actualizados"] == 1    # solo el 101 mutó
    assert m3["vectores_sin_cambio"] == 2      # 102 y 201 intactos
    assert _count(conn, "gold_embeddings") == 3  # COUNT estable (in-place)

    after = conn.execute(
        "SELECT text_hash, embedding_vector FROM gold_embeddings WHERE item_id = 101"
    ).fetchone()
    assert after[0] != before[0]  # el text_hash cambió
    assert after[1] != before[1]  # el vector se regeneró in-place
