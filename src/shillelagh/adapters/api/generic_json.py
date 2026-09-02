"""
An adapter for fetching JSON data.
"""

# pylint: disable=invalid-name

import logging
import time
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Optional, Union

import jsonpath
import prison
from requests.exceptions import RequestException
from yarl import URL

from shillelagh.adapters.base import Adapter
from shillelagh.exceptions import ProgrammingError
from shillelagh.fields import Field, Order
from shillelagh.filters import Filter
from shillelagh.lib import (
    SimpleCostModel,
    analyze,
    flatten,
    get_session,
    limit_hint_stop_after,
    paginate_http,
)
from shillelagh.typing import Maybe, RequestedOrder, Row

_logger = logging.getLogger(__name__)

SUPPORTED_PROTOCOLS = {"http", "https"}
AVERAGE_NUMBER_OF_ROWS = 100
REQUEST_HEADERS_KEY = "_s_headers"
NEXT_PAGE_KEY = "_s_next"
PAGE_PARAM_KEY = "_s_page"
PER_PAGE_PARAM_KEY = "_s_per_page"
PAGE_SIZE_KEY = "_s_page_size"
CURSOR_PATH_KEY = "_s_cursor"
CURSOR_PARAM_KEY = "_s_cursor_param"
OFFSET_PARAM_KEY = "_s_offset"
LIMIT_PARAM_KEY = "_s_limit"
CACHE_EXPIRATION = timedelta(minutes=3)
DEFAULT_MAX_PAGES = 100
DEFAULT_MAX_RETRIES = 3
DEFAULT_RETRY_BACKOFF = 0.5
DEFAULT_FIRST_PAGE = 1
DEFAULT_FIRST_OFFSET = 0
DEFAULT_CURSOR_PARAM = "page_token"
MAX_RETRY_SLEEP = 60.0
RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})
SHILLELAGH_QUERY_KEYS = frozenset(
    {
        REQUEST_HEADERS_KEY,
        NEXT_PAGE_KEY,
        PAGE_PARAM_KEY,
        PER_PAGE_PARAM_KEY,
        PAGE_SIZE_KEY,
        CURSOR_PATH_KEY,
        CURSOR_PARAM_KEY,
        OFFSET_PARAM_KEY,
        LIMIT_PARAM_KEY,
    },
)


def drop_query_keys(parsed: URL, keys: frozenset[str]) -> URL:
    """
    Remove Shillelagh-specific query parameters from a URL.
    """
    return parsed.with_query(
        {k: v for k, v in parsed.query.items() if k not in keys},
    )


NEXT_URL_OBJECT_KEYS = ("href", "url", "uri")


def coerce_next_url(value: Any, next_page_path: str) -> Optional[str]:
    """
    Turn a JSONPath match into a next-page URL string.

    Strings are used as-is. Objects use the first non-empty ``href``,
    ``url``, or ``uri`` key (HAL-style links). ``None``, empty values, or
    an object without those keys mean there is no next page.
    """
    if value is None or value == "" or value is False:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        for key in NEXT_URL_OBJECT_KEYS:
            candidate = value.get(key)
            if isinstance(candidate, str) and candidate:
                return candidate
        return None

    raise ProgrammingError(
        f"Next page path {next_page_path!r} must point to a URL string "
        f"or an object with href/url/uri, got {type(value).__name__}",
    )


def resolve_next_url(
    current_url: str,
    payload: Any,
    next_page_path: str,
) -> Optional[str]:
    """
    Extract the next page URL from a JSON payload.

    Relative URLs are resolved against ``current_url``. ``None``, a missing
    path, or an empty string mean there is no next page.
    """
    matches = jsonpath.findall(next_page_path, payload)
    if not matches:
        return None

    value = coerce_next_url(matches[0], next_page_path)
    if value is None:
        return None

    return str(URL(current_url).join(URL(value)))


def normalize_row(row: Any) -> dict[str, Any]:
    """
    Convert a JSONPath match into a row dictionary.
    """
    if isinstance(row, list):
        return {f"col_{i}": value for i, value in enumerate(row)}
    if isinstance(row, str):
        return {"col_0": row}
    if row is None:
        return {}
    return dict(row)


def parse_retry_after(response: Any) -> Optional[float]:
    """
    Parse a Retry-After header into a sleep delay in seconds.
    """
    value = response.headers.get("Retry-After")
    if not value:
        return None
    try:
        return min(float(value), MAX_RETRY_SLEEP)
    except ValueError:
        pass
    try:
        retry_at = parsedate_to_datetime(value)
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=timezone.utc)
        delay = (retry_at - datetime.now(timezone.utc)).total_seconds()
        return min(max(delay, 0.0), MAX_RETRY_SLEEP)
    except (TypeError, ValueError, OverflowError, IndexError):
        return None


def format_http_error(response: Any) -> str:
    """
    Build an error message from an HTTP response.
    """
    try:
        payload = response.json()
        return str(payload["error"]["message"])
    except (ValueError, KeyError, TypeError, AttributeError):
        return f"HTTP {response.status_code}"


def retry_delay(response: Optional[Any], attempt: int) -> float:
    """
    Delay before the next retry: Retry-After, else exponential backoff.
    """
    if response is not None:
        delay = parse_retry_after(response)
        if delay is not None:
            return delay
    return float(min(DEFAULT_RETRY_BACKOFF * (2**attempt), MAX_RETRY_SLEEP))


def next_url_from_link_header(response: Any, current_url: str) -> Optional[str]:
    """
    Extract ``rel=next`` from an RFC 5988 Link header.
    """
    links = getattr(response, "links", None) or {}
    next_link = links.get("next")
    if not isinstance(next_link, dict):
        return None
    href = next_link.get("url") or next_link.get("href")
    if not isinstance(href, str) or not href:
        return None
    return str(URL(current_url).join(URL(href)))


def apply_page_query_params(
    url: str,
    page_param: str,
    first_page: int,
    per_page_param: Optional[str] = None,
    per_page: Optional[int] = None,
) -> str:
    """
    Set the page (and optional page size) query parameters on a URL.
    """
    parsed = URL(url)
    query = dict(parsed.query)
    if page_param not in query:
        query[page_param] = str(first_page)
    if per_page_param is not None and per_page is not None:
        query[per_page_param] = str(per_page)
    return str(parsed.with_query(query))


def increment_page_url(url: str, page_param: str, first_page: int) -> str:
    """
    Increment the page query parameter on a URL.
    """
    parsed = URL(url)
    query = dict(parsed.query)
    raw = query.get(page_param)
    if raw is None:
        current = first_page
    else:
        try:
            current = int(raw)
        except ValueError:
            current = first_page
    query[page_param] = str(current + 1)
    return str(parsed.with_query(query))


def extract_cursor(payload: Any, cursor_path: str) -> Optional[str]:
    """
    Extract a pagination cursor from a JSON payload.
    """
    matches = jsonpath.findall(cursor_path, payload)
    if not matches:
        return None

    value = matches[0]
    if value is None or value == "" or isinstance(value, bool):
        return None
    if isinstance(value, (str, int)):
        return str(value)

    raise ProgrammingError(
        f"Cursor path {cursor_path!r} must point to a string or integer, "
        f"got {type(value).__name__}",
    )


def apply_cursor_query_param(url: str, cursor_param: str, token: str) -> str:
    """
    Set the cursor query parameter on a URL.
    """
    parsed = URL(url)
    query = dict(parsed.query)
    query[cursor_param] = token
    return str(parsed.with_query(query))


def apply_offset_query_params(
    url: str,
    offset_param: str,
    first_offset: int,
    limit_param: Optional[str] = None,
    per_page: Optional[int] = None,
) -> str:
    """
    Set the offset (and optional limit) query parameters on a URL.
    """
    parsed = URL(url)
    query = dict(parsed.query)
    if offset_param not in query:
        query[offset_param] = str(first_offset)
    if limit_param is not None and per_page is not None:
        query[limit_param] = str(per_page)
    return str(parsed.with_query(query))


def increment_offset_url(
    url: str,
    offset_param: str,
    first_offset: int,
    step: int,
) -> str:
    """
    Increment the offset query parameter on a URL.
    """
    parsed = URL(url)
    query = dict(parsed.query)
    raw = query.get(offset_param)
    if raw is None:
        current = first_offset
    else:
        try:
            current = int(raw)
        except ValueError:
            current = first_offset
    query[offset_param] = str(current + step)
    return str(parsed.with_query(query))


class GenericJSONAPI(Adapter):  # pylint: disable=too-many-instance-attributes
    """
    An adapter for fetching JSON data.
    """

    safe = True

    supports_limit = False
    supports_offset = False
    supports_limit_hint = True
    supports_requested_columns = True

    content_type = "application/json"
    default_path = "$[*]"
    cache_name = "generic_json_cache"

    @classmethod
    def supports(cls, uri: str, fast: bool = True, **kwargs: Any) -> Optional[bool]:
        parsed = URL(uri)
        if parsed.scheme not in SUPPORTED_PROTOCOLS:
            return False
        if fast:
            return Maybe

        if parsed.query.get(REQUEST_HEADERS_KEY) is not None:
            request_headers = prison.loads(parsed.query[REQUEST_HEADERS_KEY])
        else:
            request_headers = kwargs.get("request_headers", {})
        parsed = drop_query_keys(parsed, SHILLELAGH_QUERY_KEYS)

        cache_expiration = kwargs.get(
            "cache_expiration",
            CACHE_EXPIRATION.total_seconds(),
        )
        session = get_session(
            request_headers,
            cls.cache_name,
            timedelta(seconds=cache_expiration),
        )
        response = session.head(str(parsed))
        return cls.content_type in response.headers.get("content-type", "")

    @classmethod
    def parse_uri(
        cls,
        uri: str,
    ) -> Union[tuple[str, str], tuple[str, str, dict[str, str]]]:
        parsed = URL(uri)

        path = parsed.fragment or cls.default_path
        parsed = parsed.with_fragment("")

        if parsed.query.get(REQUEST_HEADERS_KEY) is not None:
            request_headers = prison.loads(parsed.query[REQUEST_HEADERS_KEY])
            parsed = drop_query_keys(parsed, frozenset({REQUEST_HEADERS_KEY}))
            return str(parsed), path, request_headers

        # Leave ``_s_next`` / ``_s_page`` / ``_s_cursor`` / ``_s_offset``
        # (and related keys) on the URI so ``__init__`` can override
        # adapter_kwargs. ``_s_headers`` is returned as a positional
        # argument instead.
        return str(parsed), path

    def __init__(  # pylint: disable=too-many-arguments, too-many-positional-arguments, too-many-locals
        self,
        uri: str,
        path: Optional[str] = None,
        request_headers: Optional[dict[str, str]] = None,
        cache_expiration: float = CACHE_EXPIRATION.total_seconds(),
        next_page_path: Optional[str] = None,
        max_pages: int = DEFAULT_MAX_PAGES,
        max_retries: int = DEFAULT_MAX_RETRIES,
        follow_link_header: bool = False,
        page_param: Optional[str] = None,
        per_page_param: Optional[str] = None,
        per_page: Optional[int] = None,
        first_page: int = DEFAULT_FIRST_PAGE,
        cursor_path: Optional[str] = None,
        cursor_param: Optional[str] = None,
        offset_param: Optional[str] = None,
        limit_param: Optional[str] = None,
        first_offset: int = DEFAULT_FIRST_OFFSET,
    ):
        super().__init__()

        parsed = URL(uri)
        if parsed.query.get(NEXT_PAGE_KEY) is not None:
            next_page_path = parsed.query[NEXT_PAGE_KEY]
        if parsed.query.get(PAGE_PARAM_KEY):
            page_param = parsed.query[PAGE_PARAM_KEY]
        if parsed.query.get(PER_PAGE_PARAM_KEY):
            per_page_param = parsed.query[PER_PAGE_PARAM_KEY]
        if parsed.query.get(PAGE_SIZE_KEY) is not None:
            try:
                per_page = int(parsed.query[PAGE_SIZE_KEY])
            except (TypeError, ValueError) as ex:
                raise ProgrammingError(
                    f"Invalid {PAGE_SIZE_KEY} value: {parsed.query[PAGE_SIZE_KEY]!r}",
                ) from ex
        if parsed.query.get(CURSOR_PATH_KEY):
            cursor_path = parsed.query[CURSOR_PATH_KEY]
        if parsed.query.get(CURSOR_PARAM_KEY):
            cursor_param = parsed.query[CURSOR_PARAM_KEY]
        if parsed.query.get(OFFSET_PARAM_KEY):
            offset_param = parsed.query[OFFSET_PARAM_KEY]
        if parsed.query.get(LIMIT_PARAM_KEY):
            limit_param = parsed.query[LIMIT_PARAM_KEY]
        self.uri = str(drop_query_keys(parsed, SHILLELAGH_QUERY_KEYS))
        self.path = path or self.default_path
        self.next_page_path = next_page_path
        self.max_pages = max_pages
        self.max_retries = max_retries
        self.follow_link_header = follow_link_header
        self.page_param = page_param or None
        self.per_page_param = per_page_param or None
        self.per_page = int(per_page) if per_page is not None else None
        self.first_page = int(first_page)
        self.cursor_path = cursor_path or None
        self.cursor_param = cursor_param or DEFAULT_CURSOR_PARAM
        self.offset_param = offset_param or None
        self.limit_param = limit_param or None
        self.first_offset = int(first_offset)

        self._session = get_session(
            request_headers or {},
            self.cache_name,
            timedelta(seconds=cache_expiration),
        )

        self._set_columns()

    def _set_columns(self) -> None:
        # Infer types from the first page only; following next_page here would
        # download the whole collection just to discover columns.
        rows = list(self.get_data({}, [], paginate=False))

        column_names = list(rows[0].keys()) if rows else []

        _, order, types = analyze(iter(rows))

        self.columns = {
            column_name: types[column_name](
                filters=[],
                order=order.get(column_name, Order.NONE),
                exact=False,
            )
            for column_name in column_names
            if column_name != "rowid"
        }

    def get_columns(self) -> dict[str, Field]:
        return self.columns

    get_cost = SimpleCostModel(AVERAGE_NUMBER_OF_ROWS)

    def _request(self, url: str) -> Any:
        """
        GET a URL, retrying transient failures.

        Returns the first response that is not a retryable error.
        """
        last_response = None
        last_exception: Optional[BaseException] = None
        for attempt in range(self.max_retries + 1):
            try:
                response = self._session.get(url)
            except RequestException as ex:
                last_exception = ex
                last_response = None
                if attempt >= self.max_retries:
                    break
                delay = retry_delay(None, attempt)
                _logger.warning(
                    "Request to %s failed (%s); retrying in %.1fs",
                    url,
                    ex,
                    delay,
                )
                time.sleep(delay)
                continue

            if response.status_code in RETRYABLE_STATUS_CODES:
                last_response = response
                last_exception = None
                if attempt >= self.max_retries:
                    break
                delay = retry_delay(response, attempt)
                _logger.warning(
                    "HTTP %s for %s; retrying in %.1fs",
                    response.status_code,
                    url,
                    delay,
                )
                time.sleep(delay)
                continue

            return response

        if last_response is not None:
            message = format_http_error(last_response)
            raise ProgrammingError(
                f"Error: {message} after {self.max_retries} retries",
            )
        raise ProgrammingError(
            f"Error fetching {url} after {self.max_retries} retries: {last_exception}",
        ) from last_exception

    def _fetch_payload(self, url: str) -> tuple[Any, Any]:
        """
        GET a URL and return the decoded JSON payload and response.

        Retries on 429/502/503/504 and connection errors, honoring Retry-After.
        """
        response = self._request(url)
        payload = response.json()
        if not response.ok:
            raise ProgrammingError(f"Error: {payload['error']['message']}")
        return payload, response

    def _resolve_next_url(self, current_url: str, payload: Any) -> Optional[str]:
        """
        Resolve the next-page URL from a JSON payload.
        """
        if not self.next_page_path:
            return None
        return resolve_next_url(current_url, payload, self.next_page_path)

    def _extract_cursor(self, payload: Any) -> Optional[str]:
        """
        Extract a pagination cursor from a JSON payload.
        """
        if not self.cursor_path:
            return None
        return extract_cursor(payload, self.cursor_path)

    def _rows_from_payload(
        self,
        payload: Any,
        requested_columns: Optional[set[str]],
    ) -> Iterator[dict[str, Any]]:
        """
        Yield row dictionaries from a JSON payload.
        """
        for row in jsonpath.findall(self.path, payload):
            row = normalize_row(row)
            yield {
                k: v
                for k, v in row.items()
                if requested_columns is None or k in requested_columns
            }

    def _next_page_url(  # pylint: disable=too-many-return-statements
        self,
        url: str,
        payload: Any,
        response: Any,
        page_rows: int,
    ) -> Optional[str]:
        """
        Build the next page URL from the current response.
        """
        if self.next_page_path or self.follow_link_header:
            next_url = None
            if self.next_page_path:
                next_url = self._resolve_next_url(url, payload)
            if not next_url and self.follow_link_header:
                next_url = next_url_from_link_header(response, url)
            return next_url
        if self.cursor_path:
            token = self._extract_cursor(payload)
            if token is None:
                return None
            return apply_cursor_query_param(
                url,
                self.cursor_param,
                token,
            )
        if self.page_param:
            if page_rows == 0:
                return None
            return increment_page_url(
                url,
                self.page_param,
                self.first_page,
            )
        if self.offset_param:
            if page_rows == 0:
                return None
            if self.per_page is not None and page_rows < self.per_page:
                return None
            step = self.per_page if self.per_page is not None else page_rows
            return increment_offset_url(
                url,
                self.offset_param,
                self.first_offset,
                step,
            )
        return None

    def get_data(  # pylint: disable=unused-argument, too-many-arguments, too-many-positional-arguments
        self,
        bounds: dict[str, Filter],
        order: list[tuple[str, RequestedOrder]],
        requested_columns: Optional[set[str]] = None,
        **kwargs: Any,
    ) -> Iterator[Row]:
        url = self.uri
        if self.page_param and not self.cursor_path:
            url = apply_page_query_params(
                url,
                self.page_param,
                self.first_page,
                self.per_page_param,
                self.per_page,
            )
        elif self.offset_param and not self.cursor_path:
            url = apply_offset_query_params(
                url,
                self.offset_param,
                self.first_offset,
                self.limit_param,
                self.per_page,
            )

        def get_rows(payload: Any, _response: Any) -> Iterator[dict[str, Any]]:
            for row in self._rows_from_payload(payload, requested_columns):
                yield flatten(row)

        yield from paginate_http(
            url,
            self._fetch_payload,
            get_rows,
            self._next_page_url,
            max_pages=self.max_pages,
            paginate=kwargs.get("paginate", True),
            stop_after=limit_hint_stop_after(kwargs),
            logger=_logger,
        )
