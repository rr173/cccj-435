"""Minimal WSGI adapter so the same core can be hosted by a WSGI server.

The project itself only needs the stdlib server (``python -m observatory``);
this adapter is provided for environments that prefer ``app:application``.
Raw-frame uploads/downloads are streamed in chunks like the stdlib handler.
"""
from __future__ import annotations

import json
import threading
from typing import Any, Dict, Iterable, List
from urllib.parse import parse_qs

from .api import (LimitedReader, error_response, handle_request, json_response,
                  match_download_path, match_product_download_path,
                  match_product_upload_path, match_upload_path, upload_meta,
                  _norm_path)
from .engine import ObservatoryService

_service: "ObservatoryService | None" = None
_service_lock = threading.Lock()


def get_service() -> ObservatoryService:
    global _service
    if _service is None:
        with _service_lock:
            if _service is None:
                _service = ObservatoryService()
    return _service


def application(environ: dict, start_response) -> Iterable[bytes]:
    service = get_service()
    method = environ.get("REQUEST_METHOD", "GET")
    path = _norm_path(environ.get("PATH_INFO", "/"))
    query: Dict[str, List[str]] = parse_qs(
        environ.get("QUERY_STRING", ""), keep_blank_values=True)

    # Streaming raw-frame upload (non-JSON content type).
    if method in ("POST", "PUT"):
        up = match_upload_path(method, path)
        ctype = (environ.get("CONTENT_TYPE") or "").lower()
        if up is not None and "json" not in ctype:
            try:
                length = int(environ.get("CONTENT_LENGTH") or -1)
                if length < 0:
                    from .archive import ArchiveError
                    raise ArchiveError(411, "length_required",
                                       "Content-Length is required")
                flat_q = {k: v[0] if v else None for k, v in query.items()}

                def header_getter(name: str):
                    return environ.get("HTTP_" + name.upper().replace("-", "_"))

                meta = upload_meta(up, flat_q, header_getter)
                status, view = service.archives.upload_stream(
                    meta, LimitedReader(environ["wsgi.input"], length), length)
                payload = {"ok": True, "archive": view, **view}
                _, data, headers = json_response(status, payload)
            except Exception as exc:  # noqa: BLE001
                status, data, headers = error_response(exc)
            reason = {200: "OK", 201: "Created", 400: "Bad Request",
                      404: "Not Found", 409: "Conflict", 411: "Length Required",
                      413: "Payload Too Large", 422: "Unprocessable Entity",
                      500: "Internal Server Error"}.get(status, "OK")
            start_response(f"{status} {reason}", list(headers.items()))
            return [data]

        # Streaming worker data-product upload (hash-verified, atomic commit).
        pup = match_product_upload_path(method, path)
        if pup is not None and "json" not in ctype:
            try:
                length = int(environ.get("CONTENT_LENGTH") or -1)
                if length < 0:
                    from .calibration import CalibrationError
                    raise CalibrationError(411, "length_required",
                                           "Content-Length is required")
                flat_q = {k: v[0] if v else None for k, v in query.items()}

                def header_getter(name: str):
                    return environ.get("HTTP_" + name.upper().replace("-", "_"))

                worker_id = str(flat_q.get("worker_id")
                                or header_getter("X-Worker-Id")
                                or "anonymous-worker")
                sha = flat_q.get("sha256") or header_getter("X-Content-Sha256")
                view = service.calibration.complete_request(
                    pup["request_id"], worker_id,
                    LimitedReader(environ["wsgi.input"], length), length,
                    declared_sha256=sha)
                payload = {"ok": True, "request": view, **view}
                _, data, headers = json_response(200, payload)
                status = 200
            except Exception as exc:  # noqa: BLE001
                status, data, headers = error_response(exc)
            reason = {200: "OK", 400: "Bad Request", 404: "Not Found",
                      409: "Conflict", 411: "Length Required",
                      422: "Unprocessable Entity",
                      500: "Internal Server Error"}.get(status, "OK")
            start_response(f"{status} {reason}", list(headers.items()))
            return [data]

    # Streaming raw-frame download.
    if method == "GET":
        key = match_download_path(method, path)
        if key is not None:
            try:
                res = service.archives.open_content(key)
            except Exception as exc:  # noqa: BLE001
                status, data, headers = error_response(exc)
                reason = {400: "Bad Request", 404: "Not Found",
                          409: "Conflict", 410: "Gone",
                          500: "Internal Server Error"}.get(status, "OK")
                start_response(f"{status} {reason}", list(headers.items()))
                return [data]
            start_response("200 OK", list(res["headers"].items()))
            return res["chunks"]
        pkey = match_product_download_path(method, path)
        if pkey is not None:
            try:
                res = service.calibration.open_product_content(pkey)
            except Exception as exc:  # noqa: BLE001
                status, data, headers = error_response(exc)
                reason = {400: "Bad Request", 404: "Not Found",
                          409: "Conflict", 410: "Gone",
                          500: "Internal Server Error"}.get(status, "OK")
                start_response(f"{status} {reason}", list(headers.items()))
                return [data]
            start_response("200 OK", list(res["headers"].items()))
            return res["chunks"]

    body: Any = {}
    try:
        length = int(environ.get("CONTENT_LENGTH") or 0)
        if length > 0:
            raw = environ["wsgi.input"].read(length)
            if raw:
                body = json.loads(raw.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        status, data, headers = error_response(exc)
        start_response(f"{status} Bad Request", list(headers.items()))
        return [data]

    try:
        status, payload = handle_request(service, method, path, query, body)
        _, data, headers = json_response(status, payload)
    except Exception as exc:  # noqa: BLE001
        status, data, headers = error_response(exc)
    reason = {200: "OK", 201: "Created", 400: "Bad Request", 404: "Not Found",
              409: "Conflict", 500: "Internal Server Error"}.get(status, "OK")
    start_response(f"{status} {reason}", list(headers.items()))
    return [data]
