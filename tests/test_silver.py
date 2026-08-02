"""Pruebas de la capa Silver (§6 #1, #2, #5) — sin API, payloads mockeados.

  * §6 #1: payloads válidos -> tablas silver; malformados -> silver_quarantine
           con `error_reason` no vacío.
  * §6 #2: idempotencia UPSERT -> COUNT(*) estable, campos actualizados (no
           duplica), `filas_nuevas = 0` en la segunda pasada.
  * §6 #5: un lote con `tasa_cuarentena > 20 %` hace fallar el pipeline
           (`QuarantineThresholdExceeded`, exit code != 0 sin captura).
"""

from __future__ import annotations

import copy

import pytest

from src import silver


def _count(conn, table):
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


# --------------------------------------------------------------------------- #
# §6 #1 — Validación Silver: válidos pasan; malformados -> cuarentena
# --------------------------------------------------------------------------- #
def test_valid_payloads_pass_malformed_go_to_quarantine(conn, payloads, seed_bronze):
    # Lote con mayoría válida (tasa_cuarentena <= 20 %) para aislar el §6 #1 del
    # umbral del §6 #5: 8 válidos + 2 malformados = 10 (tasa = 20 %, no la excede).
    items = [
        ("topstories", payloads["valid_story"]),        # story válida (id 101)
        ("askstories", payloads["valid_ask_story"]),    # ask story válida (id 102)
        ("jobstories", payloads["valid_job"]),          # job válido (id 201)
        ("item_comment", payloads["valid_comment"]),    # comentario válido (parent=101)
    ]
    # Rellena con stories válidas de ids distintos (clave natural única).
    for new_id in range(110, 114):
        extra = copy.deepcopy(payloads["valid_story"])
        extra["id"] = new_id
        items.append(("topstories", extra))
    # Malformados -> cuarentena.
    items.append(("topstories", payloads["malformed_story"]))   # sin by/title
    items.append(("item_comment", payloads["malformed_comment"]))  # sin text

    seed_bronze("batch_001", items)

    metrics = silver.process_batch("batch_001", conn=conn)

    # Válidos aterrizan en sus tablas.
    assert _count(conn, "silver_stories") == 6   # 101, 102, 110-113
    assert _count(conn, "silver_jobs") == 1
    assert _count(conn, "silver_comments") == 1

    # Malformados -> cuarentena (2) con error_reason no vacío.
    q_rows = conn.execute(
        "SELECT raw_item_id, error_reason FROM silver_quarantine"
    ).fetchall()
    assert len(q_rows) == 2
    quarantined_ids = {rid for rid, _ in q_rows}
    assert quarantined_ids == {301, 1099}
    for _rid, reason in q_rows:
        assert reason and reason.strip(), "error_reason no debe estar vacío"

    assert metrics["registros_cuarentena"] == 2
    assert metrics["registros_procesados"] == 10
    assert metrics["umbral_excedido"] is False


# --------------------------------------------------------------------------- #
# §6 #2 — Idempotencia UPSERT: COUNT estable + actualiza (no duplica)
# --------------------------------------------------------------------------- #
def test_upsert_idempotent_updates_not_duplicates(conn, payloads, seed_bronze):
    # 1ª pasada (batch_001): story con score original.
    story_v1 = copy.deepcopy(payloads["valid_story"])
    story_v1["score"] = 42
    seed_bronze("batch_001", [("topstories", story_v1)])
    m1 = silver.process_batch("batch_001", conn=conn)

    assert _count(conn, "silver_stories") == 1
    assert m1["filas_nuevas_total"] == 1
    score_after_1 = conn.execute(
        "SELECT score FROM silver_stories WHERE id = 101"
    ).fetchone()[0]
    assert score_after_1 == 42

    # 2ª pasada (batch_002, re-ingesta seeded): mismo id, campo volátil cambiado.
    story_v2 = copy.deepcopy(payloads["valid_story"])
    story_v2["score"] = 99  # el score muta en HN entre corridas
    seed_bronze("batch_002", [("topstories", story_v2)])
    m2 = silver.process_batch("batch_002", conn=conn)

    # COUNT(*) constante -> no duplica por clave natural.
    assert _count(conn, "silver_stories") == 1
    # filas_nuevas = 0 en la 2ª pasada (UPSERT actualiza, no inserta).
    assert m2["filas_nuevas_total"] == 0
    assert m2["filas_nuevas"]["silver_stories"] == 0
    # El campo volátil se actualizó in-place.
    score_after_2 = conn.execute(
        "SELECT score, source_batch_id FROM silver_stories WHERE id = 101"
    ).fetchone()
    assert score_after_2[0] == 99
    assert score_after_2[1] == "batch_002"  # linaje actualizado


# --------------------------------------------------------------------------- #
# §6 #5 — Umbral de cuarentena > 20 % hace fallar el pipeline
# --------------------------------------------------------------------------- #
def test_quarantine_threshold_exceeded_raises(conn, payloads, seed_bronze):
    # 5 ítems, 2 malformados -> tasa 40 % > 20 % -> debe fallar.
    seed_bronze(
        "batch_bad",
        [
            ("topstories", payloads["valid_story"]),
            ("askstories", payloads["valid_ask_story"]),
            ("jobstories", payloads["valid_job"]),
            ("topstories", payloads["malformed_story"]),
            ("item_comment", payloads["malformed_comment"]),
        ],
    )

    with pytest.raises(silver.QuarantineThresholdExceeded) as excinfo:
        silver.process_batch("batch_bad", conn=conn)

    metrics = excinfo.value.metrics
    assert metrics["tasa_cuarentena"] > silver.QUARANTINE_THRESHOLD
    assert metrics["tasa_cuarentena"] == pytest.approx(2 / 5)
    assert metrics["umbral_excedido"] is True


def test_quarantine_threshold_within_limit_passes(conn, payloads, seed_bronze):
    # 5 válidos, 0 malformados -> tasa 0 % <= 20 % -> no falla.
    seed_bronze(
        "batch_ok",
        [
            ("topstories", payloads["valid_story"]),
            ("askstories", payloads["valid_ask_story"]),
            ("jobstories", payloads["valid_job"]),
            ("item_comment", payloads["valid_comment"]),
        ],
    )
    metrics = silver.process_batch("batch_ok", conn=conn)
    assert metrics["registros_cuarentena"] == 0
    assert metrics["umbral_excedido"] is False
