"""SDMX fetches and shared structure caches for the CLI and MCP tools."""

import asyncio
import contextvars
import re
import time
from typing import Any, Dict, List, Optional, Tuple

import httpx

from ...config import (
    SDMX_BASE_URL,
    SDMX_DATA_XML_ACCEPT,
    SDMX_STRUCTURE_ATTEMPTS,
    SDMX_STRUCTURE_CACHE_TTL,
    SDMX_STRUCTURE_FALLBACK_TTL,
    SDMX_STRUCTURE_TIMEOUT,
    SDMX_XML_ACCEPT,
)
from ...util.logger import log_server_debug
from ...util.sdmx_xml import (
    align_dimension_ids,
    check_sdmx_key,
    dataflow_id,
    flatten_sdmx_xml,
    parse_dsd_labels,
)
from ..client import make_sdmx_get
from .wds_fallback import fetch_wds_structure_xml, is_fallback_structure

# productId → (fetched_at, structure XML text). Shared by data fetches (for labels)
# and the structure tools, so a typical structure → data workflow fetches the DSD once.
_structure_cache: Dict[int, Tuple[float, str]] = {}


# A complete DSD ends with the closing root element (</mes:Structure>).
_STRUCTURE_END = re.compile(r"</(?:\w+:)?Structure>\s*$")


def _is_complete_structure(text: str) -> bool:
    return bool(_STRUCTURE_END.search(text[-200:]))


# productId → (built_at, structure XML from WDS metadata), used while StatCan's DSD is
# truncated (#175). Short-lived so the real DSD is tried again soon.
_fallback_structure_cache: Dict[int, Tuple[float, str]] = {}

# Set when this request's labels came from WDS metadata, so tools can say so (#175).
# Each MCP request runs in its own task, so this doesn't leak between requests.
_used_fallback: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "statcan_dsd_fallback", default=False
)

STRUCTURE_FALLBACK_NOTE = "Labels come from WDS metadata because StatCan's SDMX structure for this table was incomplete."


def used_structure_fallback() -> bool:
    """Whether a structure fetched in this request came from WDS metadata (#175)."""
    return _used_fallback.get()


def with_fallback_note(result: Dict[str, Any]) -> Dict[str, Any]:
    """Add STRUCTURE_FALLBACK_NOTE to a tool result's _message when labels came from WDS."""
    if used_structure_fallback() and isinstance(result, dict) and "error" not in result:
        result["_message"] = " ".join(
            m for m in (result.get("_message"), STRUCTURE_FALLBACK_NOTE) if m
        )
    return result


async def fetch_structure_xml(product_id: int) -> str:
    """Fetch a table's Data Structure Definition (SDMX 2.1 XML), cached for an hour.

    StatCan sometimes cuts a DSD short and still answers HTTP 200. Such a body is
    retried and never cached; otherwise the table would stay broken for an hour (#145).
    If it stays truncated (or the request keeps stalling), an equivalent structure is
    built from WDS metadata and kept for a few minutes (#175).
    """
    cached = _structure_cache.get(product_id)
    if cached and time.monotonic() - cached[0] < SDMX_STRUCTURE_CACHE_TTL:
        return cached[1]
    fallback = _fallback_structure_cache.get(product_id)
    if fallback and time.monotonic() - fallback[0] < SDMX_STRUCTURE_FALLBACK_TTL:
        _used_fallback.set(True)
        return fallback[1]

    url = f"{SDMX_BASE_URL}structure/Data_Structure_{product_id}"
    try:
        for attempt in range(SDMX_STRUCTURE_ATTEMPTS):
            started = time.monotonic()
            response = await make_sdmx_get(
                url, headers={"Accept": SDMX_XML_ACCEPT}, timeout=SDMX_STRUCTURE_TIMEOUT
            )
            elapsed = time.monotonic() - started
            if _is_complete_structure(response.text):
                log_server_debug(
                    f"DSD {product_id}: {len(response.text)} chars in {elapsed:.1f}s"
                )
                _structure_cache[product_id] = (time.monotonic(), response.text)
                return response.text
            log_server_debug(
                f"DSD {product_id}: truncated body ({len(response.text)} chars, {elapsed:.1f}s), "
                f"attempt {attempt + 1}/{SDMX_STRUCTURE_ATTEMPTS}"
            )
            if attempt < SDMX_STRUCTURE_ATTEMPTS - 1:
                await asyncio.sleep(0.5 * (attempt + 1))
        problem = f"StatCan returned an incomplete structure (DSD) for table {product_id} {SDMX_STRUCTURE_ATTEMPTS} times"
        request = response.request
    except (
        httpx.TransportError
    ) as exc:  # stalls / dropped connections, after make_sdmx_get's retries
        problem = f"StatCan's structure (DSD) request for table {product_id} kept failing ({type(exc).__name__})"
        try:
            request = exc.request
        except RuntimeError:  # httpx raises when the error has no request attached
            request = None

    try:
        text = await fetch_wds_structure_xml(product_id)
    except (httpx.HTTPError, ValueError, KeyError) as exc:
        log_server_debug(f"DSD {product_id}: WDS fallback failed: {exc!r}")
        raise httpx.ReadError(
            f"{problem}, and building it from WDS metadata failed too ({type(exc).__name__}). "
            "This is a temporary StatCan fault; try again shortly.",
            request=request,
        ) from exc
    log_server_debug(
        f"DSD {product_id}: {problem}; using WDS metadata ({len(text)} chars)"
    )
    _fallback_structure_cache[product_id] = (time.monotonic(), text)
    _used_fallback.set(True)
    return text


def _period_params(
    last_n: Optional[int], start_period: Optional[str], end_period: Optional[str]
) -> Dict[str, Any]:
    if last_n is not None and (start_period or end_period):
        raise ValueError(
            "StatCan SDMX does not support combining lastNObservations with startPeriod/endPeriod. "
            "Use lastNObservations=N for recent data, or startPeriod/endPeriod for a date range."
        )
    params: Dict[str, Any] = {}
    if last_n is not None:
        params["lastNObservations"] = last_n
    if start_period:
        params["startPeriod"] = start_period
    if end_period:
        params["endPeriod"] = end_period
    return params


async def fetch_sdmx_rows(
    product_id: int,
    key: str,
    last_n: Optional[int] = None,
    start_period: Optional[str] = None,
    end_period: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], str]:
    """Fetch SDMX data for productId + key and return (flattened rows, request URL).

    Shared by get_sdmx_data, get_sdmx_vector_data, query_sdmx, fetch_sdmx_to_database and
    the statcan CLI. Rows are not capped — callers decide whether to truncate or
    store them. Data and structure are fetched concurrently; see util/sdmx_xml.py
    for why data comes as XML rather than SDMX-JSON.
    """
    params = _period_params(last_n, start_period, end_period)
    url = f"{SDMX_BASE_URL}data/DF_{product_id}/{key}"
    data_task = asyncio.ensure_future(
        make_sdmx_get(url, params=params, headers={"Accept": SDMX_DATA_XML_ACCEPT})
    )
    try:
        structure_xml = await fetch_structure_xml(product_id)
        dsd = parse_dsd_labels(structure_xml)
        # A bad key can hang StatCan for over a minute, so stop the data request early
        problem = check_sdmx_key(key, dsd, product_id)
        if problem:
            raise ValueError(problem)
        try:
            response = await data_task
        except httpx.HTTPStatusError as exc:
            raise _explain_rejection(exc) from exc
    finally:
        if not data_task.done():
            data_task.cancel()
        elif not data_task.cancelled():
            data_task.exception()  # mark retrieved, so asyncio doesn't log it at GC
    if is_fallback_structure(structure_xml):
        dsd = align_dimension_ids(dsd, response.text)
    rows = flatten_sdmx_xml(response.text, dsd)
    return rows, str(response.url)


def _explain_rejection(exc: httpx.HTTPStatusError) -> httpx.HTTPStatusError:
    """Re-word StatCan's 400/406 for a key that already matches the DSD. Keeps the
    exception type so callers (the CLI's exit codes) can still branch on status."""
    status = exc.response.status_code
    if status not in (400, 406):
        return exc
    return httpx.HTTPStatusError(
        f"StatCan rejected the query (HTTP {status}) for {exc.request.url}. The key matches "
        "the table's dimensions, so check the period format: '2024' (annual), "
        "'2024-01' (monthly), '2024-Q1' (quarterly).",
        request=exc.request,
        response=exc.response,
    )


async def fetch_sdmx_vector_rows(
    vector_id: int,
    last_n: Optional[int] = None,
    start_period: Optional[str] = None,
    end_period: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], str]:
    """Fetch observations for one vectorId and return (flattened rows, request URL).

    The table's productId (needed for labels) is read from the response header.
    """
    params = _period_params(last_n, start_period, end_period)
    url = f"{SDMX_BASE_URL}vector/v{vector_id}"
    response = await make_sdmx_get(
        url, params=params, headers={"Accept": SDMX_DATA_XML_ACCEPT}
    )
    flow = dataflow_id(response.text)
    if flow is None:
        return [], str(response.url)
    structure_xml = await fetch_structure_xml(int(flow.removeprefix("DF_")))
    dsd = parse_dsd_labels(structure_xml)
    if is_fallback_structure(structure_xml):
        dsd = align_dimension_ids(dsd, response.text)
    rows = flatten_sdmx_xml(response.text, dsd)
    return rows, str(response.url)
