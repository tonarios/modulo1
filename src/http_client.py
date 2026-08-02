"""Cliente HTTP resiliente para la API de Hacker News (§2.2 Resiliencia de Red).

`get_json(url)` hace un GET con timeout explícito, reintenta con backoff
exponencial ante errores 5xx, timeouts y errores de conexión, y devuelve `None`
cuando la API responde `null` (ítem borrado/inexistente en HN) sin lanzar.
Los errores 4xx no se reintentan. No requiere red para importarse.

Usa `requests` si está disponible; si no, cae a `urllib` de la stdlib.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any, Optional

from src.config import HTTP_BACKOFF_BASE, HTTP_MAX_RETRIES, HTTP_TIMEOUT

logger = logging.getLogger(__name__)

# Selección perezosa de backend: requests si existe, urllib como fallback.
try:  # pragma: no cover - depende del entorno
    import requests

    _HAS_REQUESTS = True
except ImportError:  # pragma: no cover
    import urllib.error
    import urllib.request

    _HAS_REQUESTS = False


def _backoff_sleep(attempt: int) -> None:
    """Espera exponencial antes del siguiente intento (attempt: 0-indexado)."""
    time.sleep(HTTP_BACKOFF_BASE * (2 ** attempt))


def get_json(
    url: str,
    timeout: int = HTTP_TIMEOUT,
    max_retries: int = HTTP_MAX_RETRIES,
) -> Optional[Any]:
    """GET a `url` y parsea la respuesta JSON.

    Devuelve el objeto decodificado, o `None` si el cuerpo es JSON `null`
    (ítem borrado/inexistente en HN — se descarta sin abortar el lote).

    Reintenta hasta `max_retries` veces con backoff exponencial ante:
      - errores 5xx del servidor,
      - timeouts,
      - errores de conexión.
    Los errores 4xx **no** se reintentan (fallo del cliente) y elevan excepción.
    Si se agotan los reintentos, se eleva la última excepción.
    """
    last_exc: Optional[Exception] = None

    for attempt in range(max_retries):
        try:
            if _HAS_REQUESTS:
                text = _get_with_requests(url, timeout)
            else:
                text = _get_with_urllib(url, timeout)
        except _RetryableError as exc:
            last_exc = exc
            logger.warning(
                "GET %s falló (intento %d/%d): %s",
                url, attempt + 1, max_retries, exc,
            )
            if attempt < max_retries - 1:
                _backoff_sleep(attempt)
            continue

        # Éxito de red: parsear JSON. `null` -> None (ítem borrado/inexistente).
        return json.loads(text)

    # Reintentos agotados.
    assert last_exc is not None
    raise last_exc


class _RetryableError(Exception):
    """Error transitorio (5xx / timeout / conexión) que amerita reintento."""


def _get_with_requests(url: str, timeout: int) -> str:
    """Backend `requests`. Eleva `_RetryableError` en fallos transitorios."""
    try:
        resp = requests.get(url, timeout=timeout)
    except (requests.Timeout, requests.ConnectionError) as exc:
        raise _RetryableError(f"conexión/timeout: {exc}") from exc

    if 500 <= resp.status_code < 600:
        raise _RetryableError(f"HTTP {resp.status_code} del servidor")
    # 4xx (y cualquier otro no-2xx) -> error del cliente, no se reintenta.
    resp.raise_for_status()
    return resp.text


def _get_with_urllib(url: str, timeout: int) -> str:
    """Backend `urllib` (stdlib). Eleva `_RetryableError` en fallos transitorios."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        if 500 <= exc.code < 600:
            raise _RetryableError(f"HTTP {exc.code} del servidor") from exc
        raise  # 4xx: error del cliente, no se reintenta.
    except (urllib.error.URLError, TimeoutError) as exc:
        raise _RetryableError(f"conexión/timeout: {exc}") from exc
