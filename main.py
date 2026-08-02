"""CLI del Pipeline Medallón (Hacker News) — integración final Bronze→Silver→Gold.

Orquesta las capas ya construidas (`src/bronze.py`, `src/silver.py`, `src/gold.py`,
`src/search.py`) en un único punto de entrada por línea de comandos, siguiendo el
protocolo de idempotencia del PRD §6.

Acciones (mutuamente excluyentes):

  * ``--batch <id>``           1ª ejecución COMPLETA bajo ese ``batch_id``:
                               Bronze (ingesta cruda + semilla de IDs) → Silver
                               (validación + UPSERT) → Gold (embeddings) →
                               (re)construcción del índice FAISS.
                               Loguea ``Nuevas filas procesadas en Silver: X`` y
                               los vectores Gold nuevos.

  * ``--reingest-seed <batch>`` 2ª ejecución *seeded*: genera un ``batch_id``
                               NUEVO, relee la semilla de IDs del batch dado,
                               **re-llama la API en vivo** sobre el mismo universo
                               de IDs, y reprocesa Silver + Gold. Éxito §2.2/§6 =
                               Silver ``filas_nuevas = 0`` y Gold
                               ``vectores_nuevos = 0`` (los mutados se actualizan
                               in-place, no duplican).

  * ``--search "<query>"``     Demo de búsqueda semántica (top-k, coseno) sobre el
                               índice FAISS ya construido.

Contrato de calidad (§4 #3): si ``tasa_cuarentena > 20 %`` en Silver, se registra
un log ERROR y el proceso termina con código de salida ``1``.

Nota: ``--batch`` y ``--reingest-seed`` llaman la API de Hacker News en vivo y
``--search`` carga el modelo de embeddings; ``python main.py --help`` NO toca red.

Ver ``docs/PRD.md`` §5 (CLI) y §6 (protocolo de idempotencia y búsqueda).
"""

from __future__ import annotations

import argparse
import logging
import sys
from typing import Optional

from src.bronze import generate_batch_id, ingest, reingest_seed
from src.config import DB_PATH, get_connection
from src.gold import build_faiss_index, process_embeddings
from src.silver import QuarantineThresholdExceeded, process_batch

logger = logging.getLogger("pipeline")


# --------------------------------------------------------------------------- #
# Helpers de reporte
# --------------------------------------------------------------------------- #
def _report_silver(metrics: dict) -> None:
    """Loguea el resultado de Silver, incluida la línea canónica del §6."""
    nuevas = metrics["filas_nuevas"]
    # Línea canónica exigida por el PRD §6 (primera ejecución).
    logger.info("Nuevas filas procesadas en Silver: %d", metrics["filas_nuevas_total"])
    logger.info(
        "  Silver detalle -> stories=%d jobs=%d comments=%d | "
        "procesados=%d cuarentena=%d (tasa=%.2f%%)",
        nuevas["silver_stories"],
        nuevas["silver_jobs"],
        nuevas["silver_comments"],
        metrics["registros_procesados"],
        metrics["registros_cuarentena"],
        metrics["tasa_cuarentena"] * 100,
    )


def _report_gold(metrics: dict) -> None:
    """Loguea el resultado de Gold (vectores nuevos/actualizados/sin cambio)."""
    logger.info(
        "Gold -> vectores_nuevos=%d vectores_actualizados=%d "
        "vectores_sin_cambio=%d (documentos=%d)",
        metrics["vectores_nuevos"],
        metrics["vectores_actualizados"],
        metrics["vectores_sin_cambio"],
        metrics["documentos_procesados"],
    )


# --------------------------------------------------------------------------- #
# Acciones
# --------------------------------------------------------------------------- #
def run_full_pipeline(batch_id: str) -> int:
    """1ª ejecución: Bronze → Silver → Gold → FAISS bajo `batch_id` (§6 paso 1).

    Usa una única conexión compartida (FK ON) para todas las capas. Devuelve el
    exit code: 0 si todo OK, 1 si Silver excede el umbral de cuarentena.
    """
    logger.info("=== Pipeline COMPLETO | batch_id=%s | db=%s ===", batch_id, DB_PATH)
    conn = get_connection()
    try:
        # --- Bronze: ingesta cruda + semilla de IDs (append-only) --------------
        bstats = ingest(batch_id, conn=conn)
        logger.info(
            "Bronze -> semillas=%d items=%d comentarios=%d nulls_descartados=%d",
            bstats["seed_lists"], bstats["items"],
            bstats["comments"], bstats["nulls_discarded"],
        )

        # --- Silver: validación Pydantic + UPSERT idempotente ------------------
        try:
            smetrics = process_batch(batch_id, conn=conn)
        except QuarantineThresholdExceeded as exc:
            logger.error("Pipeline abortado por calidad: %s", exc)
            return 1
        _report_silver(smetrics)

        # --- Gold: embeddings BLOB + índice FAISS reconstruible ----------------
        gmetrics = process_embeddings(conn=conn)
        _report_gold(gmetrics)
        index = build_faiss_index(conn=conn)
        logger.info("FAISS -> índice con %d vectores construido.", index.ntotal)

        logger.info("=== Pipeline COMPLETO finalizado OK (batch_id=%s) ===", batch_id)
        return 0
    finally:
        conn.close()


def run_reingest_seed(source_batch_id: str) -> int:
    """2ª ejecución *seeded* (§6 paso 2): batch nuevo, misma semilla de IDs.

    Genera un `batch_id` NUEVO, re-llama la API en vivo reusando la semilla de
    `source_batch_id`, reprocesa Silver y Gold, y reporta `filas_nuevas` /
    `vectores_nuevos`. Éxito §2.2/§6 = ambos en 0. Devuelve el exit code.
    """
    new_batch_id = generate_batch_id()
    logger.info(
        "=== Re-ingesta SEEDED | semilla=%s -> nuevo batch=%s | db=%s ===",
        source_batch_id, new_batch_id, DB_PATH,
    )
    conn = get_connection()
    try:
        # --- Bronze: append-only, mismo universo de IDs, batch_id nuevo --------
        bstats = reingest_seed(source_batch_id, new_batch_id=new_batch_id, conn=conn)
        logger.info(
            "Bronze (seeded) -> semillas=%d items=%d comentarios=%d "
            "nulls_descartados=%d (append-only bajo %s)",
            bstats["seed_lists"], bstats["items"], bstats["comments"],
            bstats["nulls_discarded"], new_batch_id,
        )

        # --- Silver: UPSERT -> filas_nuevas debe ser 0 -------------------------
        try:
            smetrics = process_batch(new_batch_id, conn=conn)
        except QuarantineThresholdExceeded as exc:
            logger.error("Re-ingesta abortada por calidad: %s", exc)
            return 1
        _report_silver(smetrics)

        # --- Gold: vectores_nuevos debe ser 0 (mutados -> update in-place) -----
        gmetrics = process_embeddings(conn=conn)
        _report_gold(gmetrics)
        index = build_faiss_index(conn=conn)
        logger.info("FAISS -> índice reconstruido con %d vectores.", index.ntotal)

        # --- Veredicto de idempotencia (§2.2 / §6) -----------------------------
        filas_nuevas = smetrics["filas_nuevas_total"]
        vectores_nuevos = gmetrics["vectores_nuevos"]
        idempotente = filas_nuevas == 0 and vectores_nuevos == 0
        logger.info(
            "Idempotencia §6 -> Silver filas_nuevas=%d | Gold vectores_nuevos=%d "
            "| vectores_actualizados=%d => %s",
            filas_nuevas, vectores_nuevos, gmetrics["vectores_actualizados"],
            "OK (conteo estable)" if idempotente else "REVISAR (conteo cambió)",
        )
        return 0
    finally:
        conn.close()


def run_search(query: str, top_k: int) -> int:
    """Demo de búsqueda semántica (§6 paso 3). Requiere Gold/FAISS ya construidos."""
    from src.search import semantic_search  # import diferido (carga modelo/faiss)

    logger.info("=== Búsqueda semántica | query=%r top_k=%d ===", query, top_k)
    results = semantic_search(query, top_k=top_k)
    if not results:
        logger.warning("Sin resultados. ¿Ejecutaste el pipeline (--batch) primero?")
        return 0
    for rank, r in enumerate(results, start=1):
        print(
            f"[{rank}] score={r['score']:.4f} | {r['entity_type']} "
            f"| id={r['item_id']}\n"
            f"    título: {r['title']}\n"
            f"    url:    {r['url']}"
        )
    return 0


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def build_parser() -> argparse.ArgumentParser:
    """Construye el parser: acciones mutuamente excluyentes + opciones."""
    parser = argparse.ArgumentParser(
        prog="main.py",
        description=(
            "Pipeline Medallón (Hacker News): orquesta Bronze→Silver→Gold y la "
            "búsqueda semántica. Elige UNA acción."
        ),
        epilog=(
            "Ejemplos:\n"
            "  python main.py --batch batch_001\n"
            "  python main.py --reingest-seed batch_001\n"
            "  python main.py --search \"startup funding and python developers\" --top-k 3"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--batch",
        metavar="BATCH_ID",
        help="1ª ejecución COMPLETA bajo ese batch_id (Bronze→Silver→Gold→FAISS).",
    )
    action.add_argument(
        "--reingest-seed",
        metavar="SOURCE_BATCH",
        dest="reingest_seed",
        help="2ª ejecución seeded: batch nuevo, reusa la semilla del batch dado.",
    )
    action.add_argument(
        "--search",
        metavar="QUERY",
        help="Demo de búsqueda semántica (coseno) sobre el índice FAISS.",
    )

    parser.add_argument(
        "--top-k",
        type=int,
        default=3,
        dest="top_k",
        help="Nº de resultados para --search (default: 3).",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        dest="log_level",
        help="Nivel de logging (default: INFO).",
    )
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    """Punto de entrada de la CLI. Devuelve el exit code (0 OK, 1 fallo de calidad)."""
    parser = build_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )

    if args.batch is not None:
        return run_full_pipeline(args.batch)
    if args.reingest_seed is not None:
        return run_reingest_seed(args.reingest_seed)
    if args.search is not None:
        return run_search(args.search, args.top_k)

    parser.error("No se indicó ninguna acción.")  # inalcanzable (grupo required)
    return 2


if __name__ == "__main__":
    sys.exit(main())
