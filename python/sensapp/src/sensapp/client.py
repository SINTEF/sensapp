from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import niquests
import polars as pl

from ._admin import AdminClient
from ._arrow import (
    build_upload_table,
    build_upload_table_from_polars,
    decode_query_time_series,
    decode_single_time_series,
    serialize_arrow_table,
)
from ._exceptions import SensAppHTTPError
from ._models import (
    Availability,
    HealthStatus,
    LastSample,
    MetricsCatalog,
    ReadinessStatus,
    SamplePoint,
    SeriesCatalog,
    TimeSeries,
    UploadSensorType,
    UploadValue,
    format_time,
    parse_availability,
    parse_last_sample,
    parse_metrics_catalog,
    parse_series_catalog,
)
from ._retry import DEFAULT_RETRY, NO_RETRY, RetryPolicy, send_with_retry

_ARROW_CONTENT_TYPE = "application/vnd.apache.arrow.stream"


class SensAppClient:
    """Async client for the SensApp HTTP API.

    Usage::

        async with SensAppClient("http://127.0.0.1:3000") as client:
            await client.publish("temperature", 21.5)
            series = await client.query_one("temperature[1h]")
            print(series.frame)
    """

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:3000",
        *,
        token: str | None = None,
        timeout: float = 125.0,
        write_timeout: float = 330.0,
        retry: RetryPolicy | None = DEFAULT_RETRY,
    ) -> None:
        """Create a client.

        ``timeout`` is how long a read may take and ``write_timeout`` how long a write
        may take, in seconds. They are a little above the defaults of the server (120 s
        and 300 s), so that its ``504`` answer, which says what happened, reaches the
        client before the client gives up. A write is slower than a read when its body
        is large. Lower them to fail faster, raise them with the server's.

        ``retry`` controls how overload answers (``503``/``429``) are retried, see
        `RetryPolicy`. Pass ``None`` to never retry.
        """
        self._base_url = base_url.rstrip("/")
        self._token = token
        self._retry = retry or NO_RETRY
        self._write_timeout = write_timeout
        self._session = niquests.AsyncSession(timeout=timeout)
        #: Maintenance and deletes: `AdminClient`. They need the `delete` scope, and
        #: tokens need `admin`.
        self.admin = AdminClient(self)

    @classmethod
    def from_env(
        cls,
        *,
        url_var: str = "SENSAPP_URL",
        token_var: str = "SENSAPP_TOKEN",
        default_url: str = "http://127.0.0.1:3000",
    ) -> SensAppClient:
        """Build a client from environment variables."""
        return cls(
            os.environ.get(url_var, default_url),
            token=os.environ.get(token_var),
        )

    async def close(self) -> None:
        await self._session.close()

    async def __aenter__(self) -> SensAppClient:
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.close()

    async def health_live(self) -> HealthStatus:
        data = await self._get_json("/health/live")
        return HealthStatus(status=str(data["status"]))

    async def health_ready(self) -> ReadinessStatus:
        data = await self._get_json("/health/ready")
        return ReadinessStatus(
            status=str(data["status"]),
            database=str(data["database"]),
            error=data.get("error"),
        )

    async def publish(
        self,
        sensor: str,
        value: UploadValue | list[SamplePoint] | pl.DataFrame,
        *,
        sensor_id: str | UUID | None = None,
        sensor_type: UploadSensorType | None = None,
    ) -> str:
        """Publish one sensor's samples as Arrow IPC."""
        if isinstance(value, pl.DataFrame):
            table = build_upload_table_from_polars(
                value,
                sensor_name=sensor,
                sensor_id=sensor_id,
                sensor_type=sensor_type,
            )
        elif isinstance(value, list):
            samples = value
            table = build_upload_table(
                sensor,
                samples,
                sensor_id=sensor_id,
                sensor_type=sensor_type,
            )
        else:
            samples = [SamplePoint(datetime.now(UTC), value)]
            table = build_upload_table(
                sensor,
                samples,
                sensor_id=sensor_id,
                sensor_type=sensor_type,
            )
        body = serialize_arrow_table(table)
        response = await self._post(
            "/publish",
            data=body,
            headers={"content-type": _ARROW_CONTENT_TYPE},
        )
        return response.text or ""

    async def query(
        self,
        query: str,
        *,
        start: datetime | str | None = None,
        end: datetime | str | None = None,
        step: str | None = None,
    ) -> list[TimeSeries]:
        """Run a PromQL query and return all matching series.

        ``query`` is a selector (``'temperature{room="lab"}[1h]'``), optionally inside
        ``sum``, ``avg``, ``min``, ``max`` or ``count``, grouped ``by`` or
        ``without`` labels. ``end`` defaults to now, and ``start`` to ``end`` minus
        the range of the selector (one hour without a range); a range and ``start``
        together are refused. ``step`` (a Prometheus duration such as ``"1d"``) cuts
        an aggregation in buckets that start at ``start``::

            await client.query(
                "sum by (room) (energy)",
                start=datetime(2025, 1, 1, tzinfo=UTC),
                end=datetime(2025, 2, 1, tzinfo=UTC),
                step="1d",
            )
        """
        response = await self._get(
            "/api/v1/query",
            params={
                "query": query,
                "format": "arrow",
                "start": format_time(start),
                "end": format_time(end),
                "step": step,
            },
        )
        return decode_query_time_series(response.content or b"")

    async def query_one(
        self,
        query: str,
        *,
        start: datetime | str | None = None,
        end: datetime | str | None = None,
        step: str | None = None,
    ) -> TimeSeries:
        """Run a query that must resolve to exactly one series, see `query`."""
        series_list = await self.query(query, start=start, end=end, step=step)
        if not series_list:
            raise ValueError(f"query returned no series: {query}")
        if len(series_list) != 1:
            raise ValueError(
                f"query expected exactly one series, got {len(series_list)}: {query}"
            )
        return series_list[0]

    async def list_metrics(
        self,
        *,
        name: str | None = None,
        name_regex: str | None = None,
        sensor_type: str | None = None,
    ) -> MetricsCatalog:
        """Fetch the typed DCAT metrics catalog."""
        data = await self._get_json(
            "/metrics",
            params={
                "name": name,
                "name_regex": name_regex,
                "type": sensor_type,
            },
        )
        return parse_metrics_catalog(data)

    async def list_series(
        self,
        *,
        metric: str | None = None,
        selector: str | None = None,
        limit: int | None = None,
        bookmark: str | None = None,
    ) -> SeriesCatalog:
        """Fetch the typed DCAT series catalog."""
        data = await self._get_json(
            "/series",
            params={
                "metric": metric,
                "selector": selector,
                "limit": limit,
                "bookmark": bookmark,
            },
        )
        return parse_series_catalog(data)

    async def get_series(
        self,
        series_uuid: str | UUID,
        *,
        start: datetime | str | None = None,
        end: datetime | str | None = None,
        limit: int | None = None,
        step: str | None = None,
        aggregation: str | None = None,
        simplify: bool | None = None,
        simplify_tolerance: float | None = None,
        simplify_high_quality: bool | None = None,
    ) -> TimeSeries:
        """Fetch one series by UUID and decode it into a compact TimeSeries."""
        params: dict[str, Any] = {
            "format": "arrow",
            "start": format_time(start),
            "end": format_time(end),
            "limit": limit,
            "step": step,
            "aggregation": aggregation,
            "simplify": simplify,
            "simplify_tolerance": simplify_tolerance,
            "simplify_high_quality": simplify_high_quality,
        }
        response = await self._get(f"/series/{series_uuid}", params=params)
        return decode_single_time_series(response.content or b"")

    async def last_sample(
        self,
        series_uuid: str | UUID,
        *,
        start: datetime | str | None = None,
        end: datetime | str | None = None,
    ) -> LastSample:
        """Fetch the most recent sample of a series, optionally inside a window.

        Raises `SensAppHTTPError` with status 404 when the series does not exist or has
        no sample in the window: the server gives one answer for both. Needs the
        ``read`` scope.
        """
        data = await self._get_json(
            f"/series/{series_uuid}/last",
            params={"start": format_time(start), "end": format_time(end)},
        )
        return parse_last_sample(data)

    async def availability(
        self,
        series_uuid: str | UUID,
        *,
        start: datetime | str,
        end: datetime | str,
        step: str | None = None,
    ) -> Availability:
        """Tell whether a series has samples between ``start`` and ``end`` (inclusive).

        With ``step`` (a Prometheus duration such as ``"5m"``) the window is cut in
        buckets of that width and the answer also says how many of them hold a sample.
        Raises `SensAppHTTPError` with status 404 when the series does not exist.
        Needs the ``read`` scope.
        """
        data = await self._get_json(
            f"/series/{series_uuid}/availability",
            params={
                "start": format_time(start),
                "end": format_time(end),
                "step": step,
            },
        )
        return parse_availability(data)

    async def _get_json(
        self,
        path: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> Any:
        response = await self._get(path, params=params)
        return response.json()

    async def _get(
        self,
        path: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> niquests.Response:
        url = f"{self._base_url}{path}"
        clean_params = _clean_params(params)
        response = await send_with_retry(
            lambda: self._session.get(
                url,
                params=clean_params,
                headers=self._auth_headers(),
            ),
            self._retry,
        )
        _check_response(response)
        return response

    async def _post(
        self,
        path: str,
        *,
        data: bytes | str | None = None,
        json_body: Any = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
        retry: bool = True,
    ) -> niquests.Response:
        """POST with the write timeout and the retry policy of the client.

        ``timeout`` overrides the write timeout for one request. ``retry=False`` sends
        it once, for a request that must not run twice.
        """
        url = f"{self._base_url}{path}"
        merged_headers = {**self._auth_headers(), **(headers or {})}
        response = await send_with_retry(
            lambda: self._session.post(
                url,
                data=data,
                json=json_body,
                headers=merged_headers,
                timeout=self._write_timeout if timeout is None else timeout,
            ),
            self._retry if retry else NO_RETRY,
        )
        _check_response(response)
        return response

    async def _delete(
        self,
        path: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> niquests.Response:
        """DELETE with the retry policy of the client, except after a 504 or a timeout.

        The server may still be deleting then, and a second delete would compete with
        it for the same rows.
        """
        url = f"{self._base_url}{path}"
        clean_params = _clean_params(params)
        response = await send_with_retry(
            lambda: self._session.delete(
                url,
                params=clean_params,
                headers=self._auth_headers(),
                timeout=self._write_timeout,
            ),
            self._retry,
            retry_unfinished=False,
        )
        _check_response(response)
        return response

    def _auth_headers(self) -> dict[str, str]:
        if self._token:
            return {"authorization": f"Bearer {self._token}"}
        return {}

    @property
    def base_url(self) -> str:
        """Return the normalized SensApp base URL for this client."""
        return self._base_url


def _clean_params(params: dict[str, Any] | None) -> dict[str, Any] | None:
    """Leave out the parameters that are not set, and write booleans in lowercase.

    The server only accepts ``true`` / ``false``, not Python's ``True``.
    """
    if not params:
        return None
    return {
        key: str(value).lower() if isinstance(value, bool) else value
        for key, value in params.items()
        if value is not None
    }


def _check_response(resp: niquests.Response) -> None:
    status_code = resp.status_code
    if status_code is None:
        raise SensAppHTTPError(status_code=0, message="response without a status code")
    if status_code < 400:
        return

    details: dict[str, Any] | None = None
    message = resp.text or f"HTTP {status_code}"
    try:
        payload = resp.json()
    except ValueError, json.JSONDecodeError:
        payload = None

    if isinstance(payload, dict):
        details = payload
        if len(payload) == 1:
            key, value = next(iter(payload.items()))
            message = f"{key}: {value}"
        else:
            message = str(payload)

    raise SensAppHTTPError(
        status_code=status_code,
        message=message,
        details=details,
    )
