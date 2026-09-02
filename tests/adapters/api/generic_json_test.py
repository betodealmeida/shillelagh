"""
Test the generic JSON adapter.
"""

# pylint: disable=too-many-lines, too-few-public-methods, protected-access

import re
from typing import Any, Optional

import pytest
from pytest_mock import MockerFixture
from requests.exceptions import ConnectTimeout
from requests_mock.mocker import Mocker
from yarl import URL

from shillelagh.adapters.api.generic_json import (
    GenericJSONAPI,
    apply_cursor_query_param,
    apply_offset_query_params,
    apply_page_query_params,
    extract_cursor,
    format_http_error,
    increment_offset_url,
    increment_page_url,
    next_url_from_link_header,
    parse_retry_after,
    resolve_next_url,
)
from shillelagh.backends.apsw.db import connect
from shillelagh.exceptions import ProgrammingError
from shillelagh.typing import Maybe

baseurl = URL("https://api.stlouisfed.org/fred/series")


def _mock_json_probe(requests_mock: Mocker, url: str) -> None:
    """
    Mock adapter discovery probes (Datasette, content-type HEAD).
    """
    requests_mock.get(re.compile(".*-/versions.json.*"), status_code=404)
    requests_mock.head(url, headers={"content-type": "application/json"})


def _data_get_urls(requests_mock: Mocker) -> list[str]:
    """
    Return JSON GET URLs, ignoring adapter discovery probes.
    """
    return [
        request.url
        for request in requests_mock.request_history
        if request.method == "GET" and "/-/versions.json" not in request.url
    ]


def test_generic_json(requests_mock: Mocker) -> None:
    """
    Test a simple query.
    """
    # for datassette
    requests_mock.get(re.compile(".*-/versions.json.*"), status_code=404)

    params = {
        "series_id": "GNPCA",
        "api_key": "abcdefghijklmnopqrstuvwxyz123456",
        "file_type": "json",
    }
    url = (baseurl % params).with_fragment("$.seriess[*]")
    requests_mock.head(str(url), headers={"content-type": "application/json"})
    requests_mock.get(
        str(url),
        json={
            "realtime_start": "2022-11-01",
            "realtime_end": "2022-11-01",
            "seriess": [
                {
                    "id": "GNPCA",
                    "realtime_start": "2022-11-01",
                    "realtime_end": "2022-11-01",
                    "title": "Real Gross National Product",
                    "observation_start": "1929-01-01",
                    "observation_end": "2021-01-01",
                    "frequency": "Annual",
                    "frequency_short": "A",
                    "units": "Billions of Chained 2012 Dollars",
                    "units_short": "Bil. of Chn. 2012 $",
                    "seasonal_adjustment": "Not Seasonally Adjusted",
                    "seasonal_adjustment_short": "NSA",
                    "last_updated": "2022-09-29 07:45:54-05",
                    "popularity": 16,
                    "notes": "BEA Account Code: A001RX\n\n",
                },
            ],
        },
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    sql = f'SELECT * FROM "{url}"'
    rows = list(cursor.execute(sql))
    assert rows == [
        (
            "GNPCA",
            "2022-11-01",
            "2022-11-01",
            "Real Gross National Product",
            "1929-01-01",
            "2021-01-01",
            "Annual",
            "A",
            "Billions of Chained 2012 Dollars",
            "Bil. of Chn. 2012 $",
            "Not Seasonally Adjusted",
            "NSA",
            "2022-09-29 07:45:54-05",
            16,
            "BEA Account Code: A001RX\n\n",
        ),
    ]

    requests_mock.head(
        "https://example.org/data.json",
        headers={"content-type": "application/json"},
    )
    requests_mock.get(
        "https://example.org/data.json",
        json=[{"a": 1, "b": [10, 20]}, {"a": 2, "b": [11]}],
    )
    sql = 'SELECT a, b FROM "https://example.org/data.json"'
    rows = list(cursor.execute(sql))
    assert rows == [(1, "[10, 20]"), (2, "[11]")]

    requests_mock.get(
        "https://example.org/data.json",
        json={
            "error": {"code": 1002, "message": "API key is invalid or not provided."},
        },
        status_code=500,
    )
    with pytest.raises(ProgrammingError) as excinfo:
        list(cursor.execute(sql))
    assert str(excinfo.value) == "Error: API key is invalid or not provided."


def test_generic_json_complex_type(requests_mock: Mocker) -> None:
    """
    Test a query where columns are complex.
    """
    # for datassette and other probing adapters
    requests_mock.head("https://example.org/-/versions.json", status_code=404)

    url = URL("https://example.org/")
    requests_mock.head(str(url), headers={"content-type": "application/json"})
    requests_mock.get(
        str(url),
        json=[
            {
                "foo": "bar",
                "baz": ["one", "two"],
            },
        ],
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    sql = f'SELECT * FROM "{url}"'
    rows = list(cursor.execute(sql))
    assert rows == [("bar", '["one", "two"]')]


def test_supports(requests_mock: Mocker) -> None:
    """
    Test the ``supports`` method.
    """
    requests_mock.head(
        "https://example.org/data.html",
        headers={"content-type": "text/html"},
    )
    requests_mock.head(
        "https://example.org/data.json",
        headers={"content-type": "application/json"},
    )

    assert GenericJSONAPI.supports("/etc/password") is False
    assert GenericJSONAPI.supports("https://example.org/data.html") is Maybe
    assert GenericJSONAPI.supports("https://example.org/data.html", fast=False) is False
    assert GenericJSONAPI.supports("https://example.org/data.json", fast=False) is True


def test_supports_strips_next_page(requests_mock: Mocker) -> None:
    """
    Test that ``supports`` does not send ``_s_next`` to the remote API.
    """
    supports = requests_mock.head(
        "https://example.org/data.json",
        headers={"content-type": "application/json"},
    )
    assert (
        GenericJSONAPI.supports(
            "https://example.org/data.json?_s_next=$.next_page",
            fast=False,
            cache_expiration=-1,
        )
        is True
    )
    assert "_s_next" not in supports.last_request.url


def test_request_headers(requests_mock: Mocker) -> None:
    """
    Test passing requests headers.
    """
    supports = requests_mock.head(
        "https://example.org/data.json",
        headers={"content-type": "application/json"},
    )

    # for datassette and other probing adapters
    requests_mock.head("https://example.org/-/versions.json", status_code=404)

    url = URL("https://example.org/")
    data = requests_mock.head(str(url), headers={"content-type": "application/json"})
    requests_mock.get(
        str(url),
        json=[
            {
                "foo": "bar",
                "baz": ["one", "two"],
            },
        ],
    )

    # test the supports method
    GenericJSONAPI.supports(
        "https://example.org/data.json",
        fast=False,
        request_headers={"foo": "bar"},
        cache_expiration=-1,
    )
    assert supports.last_request.headers["foo"] == "bar"

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "request_headers": {"foo": "bar"},
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    sql = f'SELECT * FROM "{url}"'
    rows = list(cursor.execute(sql))
    assert rows == [("bar", '["one", "two"]')]
    assert data.last_request.headers["foo"] == "bar"


def test_request_headers_in_url(requests_mock: Mocker) -> None:
    """
    Test passing requests headers.
    """
    supports = requests_mock.head(
        "https://example.org/data.json",
        headers={"content-type": "application/json"},
    )

    # for datassette and other probing adapters
    requests_mock.head("https://example.org/-/versions.json", status_code=404)

    url = URL("https://example.org/")
    data = requests_mock.head(str(url), headers={"content-type": "application/json"})
    requests_mock.get(
        str(url),
        json=[
            {
                "foo": "bar",
                "baz": ["one", "two"],
            },
        ],
    )

    # test the supports method
    GenericJSONAPI.supports(
        "https://example.org/data.json?_s_headers=(foo:bar)",
        fast=False,
        cache_expiration=-1,
    )
    assert supports.last_request.headers["foo"] == "bar"

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    sql = 'SELECT * FROM "https://example.org/?_s_headers=(foo:bar)"'
    rows = list(cursor.execute(sql))
    assert rows == [("bar", '["one", "two"]')]
    assert data.last_request.headers["foo"] == "bar"


def test_single_row(requests_mock: Mocker) -> None:
    """
    Test a query where the response is a single row as a dictionary.
    """
    # for datassette
    requests_mock.get(re.compile(".*-/versions.json.*"), status_code=404)

    url = "https://www.boredapi.com/api/activity?participants=1#$"
    requests_mock.head(str(url), headers={"content-type": "application/json"})
    requests_mock.get(
        str(url),
        json={
            "activity": "Solve a Rubik's cube",
            "type": "recreational",
            "participants": 1,
            "price": 0,
            "link": "",
            "key": "4151544",
            "accessibility": 0.1,
        },
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    sql = f'SELECT * FROM "{url}"'
    rows = list(cursor.execute(sql))
    assert rows == [("Solve a Rubik's cube", "recreational", 1, 0, "", "4151544", 0.1)]


def test_generic_json_array(requests_mock: Mocker) -> None:
    """
    Test a query where the response has only arrays.
    """
    # for datassette and other probing adapters
    requests_mock.get(
        "https://example.com/-/versions.json",
        status_code=404,
    )

    url = URL("https://example.com/")
    requests_mock.head(str(url), headers={"content-type": "application/json"})
    requests_mock.get(
        str(url),
        json=[
            [0, 0, 15],
            [0, 1, 8],
            [0, 2, 6],
            [0, 3, 3],
            [0, 4, 2],
            None,
        ],
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    sql = f'SELECT * FROM "{url}"'
    rows = list(cursor.execute(sql))
    assert rows == [
        (0, 0, 15),
        (0, 1, 8),
        (0, 2, 6),
        (0, 3, 3),
        (0, 4, 2),
        (None, None, None),
    ]
    assert cursor.description
    assert {t[0] for t in cursor.description} == {"col_0", "col_1", "col_2"}


def test_generic_json_string_array(requests_mock: Mocker) -> None:
    """
    Test a query where the JSONPath returns just a string.
    """
    # for datassette and other probing adapters
    requests_mock.get(re.compile(".*-/versions.json.*"), status_code=404)

    payload = {
        "lastTimestamp": "20240808022653Z",
        "project_count": 243,
        "roster_counts": {
            "superset": {"members": 65, "owners": 35},
        },
        "projects": {
            "superset": {
                "createTimestamp": "20170523163111Z",
                "modifyTimestamp": "20240617171611Z",
                "member_count": 65,
                "owner_count": 35,
                "members": [
                    "aafghahi",
                    "amitmiran",
                    "arivero",
                    "benceorlai",
                    "beto",
                ],
                "owners": [
                    "amitmiran",
                    "beto",
                    "bkyryliuk",
                    "ccwilliams",
                    "craigrueda",
                ],
                "pmc": True,
                "podling": "graduated",
            },
        },
    }
    url = URL("https://example.com/#$.projects.superset.members[*]")
    requests_mock.head(str(url), headers={"content-type": "application/json"})
    requests_mock.get(str(url), json=payload)

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    sql = f'SELECT * FROM "{url}"'
    rows = list(cursor.execute(sql))
    assert rows == [
        ("aafghahi",),
        ("amitmiran",),
        ("arivero",),
        ("benceorlai",),
        ("beto",),
    ]

    assert cursor.description
    assert {t[0] for t in cursor.description} == {"col_0"}


def test_resolve_next_url() -> None:
    """
    Test extracting and resolving the next page URL.
    """
    current = "https://example.org/items?page=1"
    assert (
        resolve_next_url(
            current,
            {"next_page": "https://example.org/items?page=2"},
            "$.next_page",
        )
        == "https://example.org/items?page=2"
    )
    assert (
        resolve_next_url(
            current,
            {"next_page": "/items?page=2"},
            "$.next_page",
        )
        == "https://example.org/items?page=2"
    )
    assert (
        resolve_next_url(
            current,
            {"paging": {"next": "https://example.org/items?page=2"}},
            "$.paging.next",
        )
        == "https://example.org/items?page=2"
    )
    assert resolve_next_url(current, {"next_page": None}, "$.next_page") is None
    assert resolve_next_url(current, {"next_page": ""}, "$.next_page") is None
    assert resolve_next_url(current, {"next_page": False}, "$.next_page") is None
    assert resolve_next_url(current, {}, "$.next_page") is None
    assert (
        resolve_next_url(
            current,
            {"links": {"next": {"href": "https://example.org/items?page=2"}}},
            "$.links.next",
        )
        == "https://example.org/items?page=2"
    )
    assert (
        resolve_next_url(
            current,
            {"links": {"next": {"url": "/items?page=2"}}},
            "$.links.next",
        )
        == "https://example.org/items?page=2"
    )
    assert (
        resolve_next_url(
            current,
            {"links": {"next": {"uri": "https://example.org/items?page=2"}}},
            "$.links.next",
        )
        == "https://example.org/items?page=2"
    )
    assert (
        resolve_next_url(
            current,
            {
                "links": {
                    "next": {"href": "", "url": "https://example.org/items?page=2"},
                },
            },
            "$.links.next",
        )
        == "https://example.org/items?page=2"
    )
    assert resolve_next_url(current, {"links": {"next": {}}}, "$.links.next") is None

    with pytest.raises(ProgrammingError) as excinfo:
        resolve_next_url(current, {"next_page": 2}, "$.next_page")
    assert "must point to a URL string" in str(excinfo.value)


def test_json_resolve_helpers_without_paths() -> None:
    """
    Test next/cursor helpers when no path is configured.
    """
    adapter = GenericJSONAPI.__new__(GenericJSONAPI)
    adapter.next_page_path = None
    adapter.cursor_path = None
    assert adapter._resolve_next_url("https://example.org/", {}) is None
    assert adapter._extract_cursor({}) is None


def test_generic_json_follows_next_page(requests_mock: Mocker) -> None:
    """
    Test following a next page URL from the JSON body.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={
            "items": [{"id": 1, "name": "one"}],
            "next_page": page2,
        },
    )
    requests_mock.get(
        page2,
        json={
            "items": [{"id": 2, "name": "two"}],
            "next_page": None,
        },
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    sql = f'SELECT id, name FROM "{page1}#$.items[*]"'
    rows = list(cursor.execute(sql))
    assert rows == [(1, "one"), (2, "two")]


def test_generic_json_next_page_in_url(requests_mock: Mocker) -> None:
    """
    Test configuring next page via the ``_s_next`` query parameter.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}], "next_page": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    sql = f'SELECT id FROM "{page1}?_s_next=$.next_page#$.items[*]"'
    rows = list(cursor.execute(sql))
    assert rows == [(1,), (2,)]

    get_urls = [
        request.url
        for request in requests_mock.request_history
        if request.method == "GET" and "/-/versions.json" not in request.url
    ]
    assert get_urls
    for url in get_urls:
        assert "_s_next" not in url


def test_generic_json_next_page_url_overrides_kwargs(
    requests_mock: Mocker,
) -> None:
    """
    Test that ``_s_next`` in the URL wins over adapter kwargs.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={
            "items": [{"id": 1}],
            "next_page": page2,
            "wrong": None,
        },
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}], "next_page": None, "wrong": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.wrong",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    sql = f'SELECT id FROM "{page1}?_s_next=$.next_page#$.items[*]"'
    rows = list(cursor.execute(sql))
    assert rows == [(1,), (2,)]


def test_generic_json_relative_next_page(requests_mock: Mocker) -> None:
    """
    Test resolving a relative next page URL.
    """
    page1 = "https://example.org/api/items"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": "/api/items?page=2"},
    )
    requests_mock.get(
        "https://example.org/api/items?page=2",
        json={"items": [{"id": 2}], "next_page": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    sql = f'SELECT id FROM "{page1}#$.items[*]"'
    rows = list(cursor.execute(sql))
    assert rows == [(1,), (2,)]


def test_generic_json_schema_does_not_follow_next_page(
    requests_mock: Mocker,
) -> None:
    """
    Test that column discovery only fetches the first page.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}], "next_page": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()
    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert rows == [(1,), (2,)]

    get_urls = [
        request.url
        for request in requests_mock.request_history
        if request.method == "GET" and "/-/versions.json" not in request.url
    ]
    assert get_urls.count(page1) == 2
    assert get_urls.count(page2) == 1


def test_generic_json_next_page_cycle(requests_mock: Mocker) -> None:
    """
    Test that a pagination cycle raises an error.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}], "next_page": page1},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    with pytest.raises(ProgrammingError) as excinfo:
        list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert "Pagination cycle detected" in str(excinfo.value)


def test_generic_json_max_pages(
    requests_mock: Mocker,
    mocker: MockerFixture,
) -> None:
    """
    Test that pagination stops with partial results when max_pages is hit.
    """
    warning = mocker.patch("shillelagh.adapters.api.generic_json._logger.warning")
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    page3 = "https://example.org/items?page=3"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}], "next_page": page3},
    )
    requests_mock.get(
        page3,
        json={"items": [{"id": 3}], "next_page": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "max_pages": 2,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert page3 not in _data_get_urls(requests_mock)
    warning.assert_called_once_with(
        "Stopping pagination after %s pages; more data may exist at %s",
        2,
        page3,
    )


def test_generic_json_ignores_next_page_without_config(
    requests_mock: Mocker,
) -> None:
    """
    Test that next_page in the payload is ignored unless configured.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}], "next_page": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert rows == [(1,)]

    get_urls = [
        request.url
        for request in requests_mock.request_history
        if request.method == "GET" and "/-/versions.json" not in request.url
    ]
    assert page2 not in get_urls


def test_generic_json_limit_does_not_fetch_extra_pages(
    requests_mock: Mocker,
) -> None:
    """
    Test that LIMIT stops HTTP pagination when SQLite does not post-filter.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 3}], "next_page": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]" LIMIT 1'))
    assert rows == [(1,)]
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_json_where_limit_fetches_until_match(
    requests_mock: Mocker,
) -> None:
    """
    Test that WHERE + LIMIT still walks pages until SQLite has a match.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}], "next_page": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(
        cursor.execute(f'SELECT id FROM "{page1}#$.items[*]" WHERE id = 2 LIMIT 1'),
    )
    assert rows == [(2,)]
    assert page2 in _data_get_urls(requests_mock)


def test_generic_json_offset_limit_fetches_needed_pages(
    requests_mock: Mocker,
) -> None:
    """
    Test that OFFSET + LIMIT fetches skipped pages but not extra ones.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    page3 = "https://example.org/items?page=3"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}], "next_page": page3},
    )
    requests_mock.get(
        page3,
        json={"items": [{"id": 3}], "next_page": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(
        cursor.execute(f'SELECT id FROM "{page1}#$.items[*]" LIMIT 1 OFFSET 1'),
    )
    assert rows == [(2,)]
    get_urls = _data_get_urls(requests_mock)
    assert page2 in get_urls
    assert page3 not in get_urls


def test_generic_json_follows_next_page_object(requests_mock: Mocker) -> None:
    """
    Test following a HAL-style next link object.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={
            "items": [{"id": 1}],
            "links": {"next": {"href": page2}},
        },
    )
    requests_mock.get(
        page2,
        json={
            "items": [{"id": 2}],
            "links": {"next": None},
        },
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.links.next",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert rows == [(1,), (2,)]


def test_generic_json_stops_on_empty_later_page(requests_mock: Mocker) -> None:
    """
    Test that an empty page after the first stops pagination.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    page3 = "https://example.org/items?page=3"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(
        page2,
        json={"items": [], "next_page": page3},
    )
    requests_mock.get(
        page3,
        json={"items": [{"id": 3}], "next_page": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert rows == [(1,)]
    get_urls = _data_get_urls(requests_mock)
    assert page2 in get_urls
    assert page3 not in get_urls


def test_parse_retry_after() -> None:
    """
    Test parsing the Retry-After header.
    """

    class Response:
        """Minimal response with headers."""

        def __init__(self, retry_after: Optional[str] = None):
            self.headers: dict[str, str] = {}
            if retry_after is not None:
                self.headers["Retry-After"] = retry_after

    assert parse_retry_after(Response("2")) == 2.0
    assert parse_retry_after(Response("0")) == 0.0
    assert parse_retry_after(Response("99999")) == 60.0
    assert parse_retry_after(Response()) is None
    assert parse_retry_after(Response("not-a-date")) is None
    assert parse_retry_after(Response("Wed, 21 Oct 2015 07:28:00 GMT")) == 0.0
    assert parse_retry_after(Response("Wed, 21 Oct 2015 07:28:00")) == 0.0


def test_generic_json_retries_429(
    requests_mock: Mocker,
    mocker: MockerFixture,
) -> None:
    """
    Test retrying a 429 on a subsequent page.
    """
    sleep = mocker.patch("shillelagh.adapters.api.generic_json.time.sleep")
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(
        page2,
        [
            {
                "status_code": 429,
                "headers": {"Retry-After": "0"},
                "json": {"error": {"message": "slow down"}},
            },
            {"json": {"items": [{"id": 2}], "next_page": None}},
        ],
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    sleep.assert_called_with(0.0)
    assert _data_get_urls(requests_mock).count(page2) == 2


def test_generic_json_retries_exhausted(
    requests_mock: Mocker,
    mocker: MockerFixture,
) -> None:
    """
    Test that pagination fails after retrying 429 too many times.
    """
    mocker.patch("shillelagh.adapters.api.generic_json.time.sleep")
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(page2, status_code=429, json={"error": {"message": "slow down"}})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "max_retries": 1,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    with pytest.raises(ProgrammingError) as excinfo:
        list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert str(excinfo.value) == "Error: slow down after 1 retries"


def test_generic_json_does_not_retry_client_errors(
    requests_mock: Mocker,
    mocker: MockerFixture,
) -> None:
    """
    Test that 4xx errors other than 429 are not retried.
    """
    sleep = mocker.patch("shillelagh.adapters.api.generic_json.time.sleep")
    page1 = "https://example.org/items"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        status_code=400,
        json={"error": {"message": "bad request"}},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    with pytest.raises(ProgrammingError) as excinfo:
        list(cursor.execute(f'SELECT id FROM "{page1}"'))
    assert str(excinfo.value) == "Error: bad request"
    sleep.assert_not_called()


def test_generic_json_retries_connection_error(
    requests_mock: Mocker,
    mocker: MockerFixture,
) -> None:
    """
    Test retrying a connection error.
    """
    mocker.patch("shillelagh.adapters.api.generic_json.time.sleep")
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
    )
    requests_mock.get(
        page2,
        [
            {"exc": ConnectTimeout},
            {"json": {"items": [{"id": 2}], "next_page": None}},
        ],
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert rows == [(1,), (2,)]


def test_next_url_from_link_header() -> None:
    """
    Test extracting rel=next from a Link header.
    """

    class Response:
        """Minimal response with parsed links."""

        def __init__(self, links: dict[str, Any]):
            self.links = links

    current = "https://example.org/items"
    assert (
        next_url_from_link_header(
            Response({"next": {"url": "https://example.org/items?page=2"}}),
            current,
        )
        == "https://example.org/items?page=2"
    )
    assert (
        next_url_from_link_header(
            Response({"next": {"url": "/items?page=2"}}),
            current,
        )
        == "https://example.org/items?page=2"
    )
    assert next_url_from_link_header(Response({}), current) is None
    assert (
        next_url_from_link_header(
            Response({"last": {"url": "https://example.org/items?page=9"}}),
            current,
        )
        is None
    )
    assert (
        next_url_from_link_header(
            Response({"next": {"href": "https://example.org/items?page=2"}}),
            current,
        )
        == "https://example.org/items?page=2"
    )
    assert next_url_from_link_header(Response({"next": {"url": ""}}), current) is None
    assert next_url_from_link_header(Response({"next": {"url": 2}}), current) is None
    assert next_url_from_link_header(Response({"next": "next"}), current) is None


def test_generic_json_follows_link_header(requests_mock: Mocker) -> None:
    """
    Test following Link: rel=next without a JSON next path.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}]},
        headers={"Link": f'<{page2}>; rel="next"'},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}]},
        headers={"Link": ""},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "follow_link_header": True,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert _data_get_urls(requests_mock).count(page2) == 1


def test_generic_json_json_next_beats_link_header(requests_mock: Mocker) -> None:
    """
    Test that a JSON next URL is preferred over Link: rel=next.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    page3 = "https://example.org/items?page=3"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": page2},
        headers={"Link": f'<{page3}>; rel="next"'},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}], "next_page": None},
    )
    requests_mock.get(
        page3,
        json={"items": [{"id": 3}]},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "follow_link_header": True,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert page3 not in _data_get_urls(requests_mock)


def test_generic_json_link_header_fallback_when_json_next_missing(
    requests_mock: Mocker,
) -> None:
    """
    Test falling back to Link when the JSON next path is empty.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": None},
        headers={"Link": f'<{page2}>; rel="next"'},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}], "next_page": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "follow_link_header": True,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert rows == [(1,), (2,)]


def test_generic_json_does_not_follow_link_header_by_default(
    requests_mock: Mocker,
) -> None:
    """
    Test that Link: rel=next is ignored unless follow_link_header=True.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}]},
        headers={"Link": f'<{page2}>; rel="next"'},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}]},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]"'))
    assert rows == [(1,)]
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_json_limit_stops_link_header_pagination(
    requests_mock: Mocker,
) -> None:
    """
    Test that LIMIT does not follow Link: rel=next.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}]},
        headers={"Link": f'<{page2}>; rel="next"'},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}]},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "follow_link_header": True,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{page1}#$.items[*]" LIMIT 1'))
    assert rows == [(1,)]
    assert page2 not in _data_get_urls(requests_mock)


def test_format_http_error() -> None:
    """
    Test HTTP error messages from JSON bodies and status codes.
    """

    class Response:
        """Minimal response for format_http_error."""

        def __init__(
            self,
            status_code: int,
            payload: Any = None,
            *,
            boom: bool = False,
        ):
            self.status_code = status_code
            self._payload = payload
            self._boom = boom

        def json(self) -> Any:
            """Decode a JSON payload, or raise if the body is not JSON."""
            if self._boom:
                raise ValueError("not json")
            return self._payload

    assert (
        format_http_error(Response(429, {"error": {"message": "slow down"}}))
        == "slow down"
    )
    assert format_http_error(Response(502, {})) == "HTTP 502"
    assert format_http_error(Response(503, boom=True)) == "HTTP 503"


def test_generic_json_retries_connection_error_exhausted(
    requests_mock: Mocker,
    mocker: MockerFixture,
) -> None:
    """
    Test that pagination fails after retrying connection errors too many times.
    """
    mocker.patch("shillelagh.adapters.api.generic_json.time.sleep")
    page1 = "https://example.org/items"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        [
            {"json": [{"id": 1}]},
            {"exc": ConnectTimeout},
            {"exc": ConnectTimeout},
        ],
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "max_retries": 1,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    with pytest.raises(ProgrammingError) as excinfo:
        list(cursor.execute(f'SELECT id FROM "{page1}"'))
    assert "after 1 retries" in str(excinfo.value)


def test_generic_json_retries_exhausted_without_json_error(
    requests_mock: Mocker,
    mocker: MockerFixture,
) -> None:
    """
    Test a retryable status with no JSON error message.
    """
    mocker.patch("shillelagh.adapters.api.generic_json.time.sleep")
    page1 = "https://example.org/items"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        [{"json": [{"id": 1}]}, {"status_code": 502, "text": "bad"}],
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "max_retries": 0,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    with pytest.raises(ProgrammingError) as excinfo:
        list(cursor.execute(f'SELECT id FROM "{page1}"'))
    assert str(excinfo.value) == "Error: HTTP 502 after 0 retries"


def test_generic_json_fetch_skips_retries_when_disabled(
    requests_mock: Mocker,
) -> None:
    """
    Test that max_retries=-1 skips the HTTP retry loop.
    """
    page1 = "https://example.org/items"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(page1, json=[{"id": 1}])

    adapter = GenericJSONAPI(page1, cache_expiration=-1)
    adapter.max_retries = -1
    with pytest.raises(ProgrammingError) as excinfo:
        adapter._fetch_payload(page1)
    assert "after -1 retries" in str(excinfo.value)


def test_generic_json_limit_hint_stops_within_page(requests_mock: Mocker) -> None:
    """
    Test that a safe LIMIT stops yielding extra rows on the same page.
    """
    page1 = "https://example.org/items"
    _mock_json_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}, {"id": 2}, {"id": 3}]},
    )

    adapter = GenericJSONAPI(
        page1,
        path="$.items[*]",
        cache_expiration=-1,
    )
    rows = list(
        adapter.get_data(
            {},
            [],
            requested_columns={"id"},
            limit=1,
            offset=0,
            limit_hint_safe=True,
        ),
    )
    assert [row["id"] for row in rows] == [1]


def test_apply_page_query_params() -> None:
    """
    Test adding page and per_page query parameters.
    """
    assert (
        apply_page_query_params("https://example.org/items", "page", 1)
        == "https://example.org/items?page=1"
    )
    assert (
        apply_page_query_params(
            "https://example.org/items?foo=bar",
            "page",
            1,
            "per_page",
            50,
        )
        == "https://example.org/items?foo=bar&page=1&per_page=50"
    )
    assert (
        apply_page_query_params("https://example.org/items?page=3", "page", 1)
        == "https://example.org/items?page=3"
    )


def test_increment_page_url() -> None:
    """
    Test incrementing the page query parameter.
    """
    assert (
        increment_page_url("https://example.org/items?page=1", "page", 1)
        == "https://example.org/items?page=2"
    )
    assert (
        increment_page_url("https://example.org/items", "page", 1)
        == "https://example.org/items?page=2"
    )
    assert (
        increment_page_url("https://example.org/items?page=abc", "page", 1)
        == "https://example.org/items?page=2"
    )


def test_supports_strips_page_params(requests_mock: Mocker) -> None:
    """
    Test that ``supports`` does not send ``_s_page`` to the remote API.
    """
    supports = requests_mock.head(
        "https://example.org/data.json",
        headers={"content-type": "application/json"},
    )
    assert (
        GenericJSONAPI.supports(
            "https://example.org/data.json?_s_page=page&_s_per_page=per_page"
            "&_s_page_size=50",
            fast=False,
            cache_expiration=-1,
        )
        is True
    )
    assert "_s_page" not in supports.last_request.url
    assert "_s_per_page" not in supports.last_request.url
    assert "_s_page_size" not in supports.last_request.url


def test_generic_json_page_param(requests_mock: Mocker) -> None:
    """
    Test walking pages via a page query parameter.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1)
    page2 = increment_page_url(page1, "page", 1)
    page3 = increment_page_url(page2, "page", 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": [{"id": 2}]})
    requests_mock.get(page3, json={"items": []})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "page_param": "page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    get_urls = _data_get_urls(requests_mock)
    assert page1 in get_urls
    assert page2 in get_urls
    assert page3 in get_urls


def test_generic_json_page_and_per_page(requests_mock: Mocker) -> None:
    """
    Test sending per_page together with page.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1, "per_page", 2)
    page2 = increment_page_url(page1, "page", 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}, {"id": 2}]})
    requests_mock.get(page2, json={"items": []})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "page_param": "page",
                "per_page_param": "per_page",
                "per_page": 2,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    for url in _data_get_urls(requests_mock):
        query = dict(URL(url).query)
        assert query.get("per_page") == "2"


def test_generic_json_page_param_in_url(requests_mock: Mocker) -> None:
    """
    Test configuring page pagination via ``_s_page``.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1)
    page2 = increment_page_url(page1, "page", 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": []})

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}?_s_page=page#$.items[*]"'))
    assert rows == [(1,)]
    for url in _data_get_urls(requests_mock):
        assert "_s_page" not in url


def test_generic_json_page_param_url_overrides_kwargs(
    requests_mock: Mocker,
) -> None:
    """
    Test that ``_s_page`` in the URL wins over adapter kwargs.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1)
    page2 = increment_page_url(page1, "page", 1)
    wrong = apply_page_query_params(base, "wrong", 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": []})
    requests_mock.get(wrong, json={"items": [{"id": 9}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "page_param": "wrong",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}?_s_page=page#$.items[*]"'))
    assert rows == [(1,)]
    assert wrong not in _data_get_urls(requests_mock)


def test_generic_json_page_param_custom_names(requests_mock: Mocker) -> None:
    """
    Test custom page parameter names and a 0-based first page.
    """
    base = "https://example.org/items"
    page0 = apply_page_query_params(base, "p", 0, "size", 10)
    page1 = increment_page_url(page0, "p", 0)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page0, json={"items": [{"id": 1}]})
    requests_mock.get(page1, json={"items": []})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "page_param": "p",
                "per_page_param": "size",
                "per_page": 10,
                "first_page": 0,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,)]
    queries = [dict(URL(url).query) for url in _data_get_urls(requests_mock)]
    assert {"p": "0", "size": "10"} in queries
    assert {"p": "1", "size": "10"} in queries


def test_generic_json_page_param_in_url_with_size(requests_mock: Mocker) -> None:
    """
    Test ``_s_per_page`` and ``_s_page_size`` on the table URL.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1, "per_page", 25)
    page2 = increment_page_url(page1, "page", 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": []})

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()
    table = f"{base}?_s_page=page&_s_per_page=per_page&_s_page_size=25#$.items[*]"
    rows = list(cursor.execute(f'SELECT id FROM "{table}"'))
    assert rows == [(1,)]
    for url in _data_get_urls(requests_mock):
        query = dict(URL(url).query)
        assert query.get("per_page") == "25"
        assert "_s_page_size" not in url


def test_generic_json_invalid_page_size_in_url(requests_mock: Mocker) -> None:
    """
    Test that a non-integer ``_s_page_size`` raises an error.
    """
    base = "https://example.org/items"
    _mock_json_probe(requests_mock, base)
    requests_mock.get(base, json={"items": [{"id": 1}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()
    table = f"{base}?_s_page=page&_s_page_size=nope#$.items[*]"
    with pytest.raises(ProgrammingError) as excinfo:
        cursor.execute(f'SELECT id FROM "{table}"')
    assert "_s_page_size" in str(excinfo.value)


def test_generic_json_page_param_stops_on_empty_first_page(
    requests_mock: Mocker,
) -> None:
    """
    Test that an empty first page does not increment the page parameter.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1)
    page2 = increment_page_url(page1, "page", 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(
        page1,
        [
            {"json": {"items": [{"id": 1}]}},
            {"json": {"items": []}},
        ],
    )
    requests_mock.get(page2, json={"items": [{"id": 2}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "page_param": "page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == []
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_json_json_next_beats_page_param(requests_mock: Mocker) -> None:
    """
    Test that a JSON next URL is preferred over incrementing page.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1)
    page2 = increment_page_url(page1, "page", 1)
    nxt = "https://example.org/items?cursor=abc"
    _mock_json_probe(requests_mock, base)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": nxt},
    )
    requests_mock.get(nxt, json={"items": [{"id": 2}], "next_page": None})
    requests_mock.get(page2, json={"items": [{"id": 9}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "page_param": "page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_json_limit_stops_page_param(requests_mock: Mocker) -> None:
    """
    Test that LIMIT does not fetch the next page when using page_param.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1)
    page2 = increment_page_url(page1, "page", 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": [{"id": 2}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "page_param": "page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]" LIMIT 1'))
    assert rows == [(1,)]
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_json_page_param_max_pages(requests_mock: Mocker) -> None:
    """
    Test that page-parameter pagination honors max_pages.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1)
    page2 = increment_page_url(page1, "page", 1)
    page3 = increment_page_url(page2, "page", 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": [{"id": 2}]})
    requests_mock.get(page3, json={"items": [{"id": 3}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "page_param": "page",
                "max_pages": 2,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert page3 not in _data_get_urls(requests_mock)


def test_generic_json_schema_does_not_increment_page(
    requests_mock: Mocker,
) -> None:
    """
    Test that schema discovery does not fetch extra pages.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1)
    page2 = increment_page_url(page1, "page", 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": [{"id": 2}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "page_param": "page",
                "cache_expiration": -1,
            },
        },
    )
    connection.cursor().execute(f'SELECT 1 FROM "{base}#$.items[*]" LIMIT 0')
    assert page2 not in _data_get_urls(requests_mock)


def test_extract_cursor() -> None:
    """
    Test extracting a pagination cursor from JSON.
    """
    assert extract_cursor({"next_token": "abc"}, "$.next_token") == "abc"
    assert extract_cursor({"next_token": 99}, "$.next_token") == "99"
    assert extract_cursor({"next_token": None}, "$.next_token") is None
    assert extract_cursor({"next_token": ""}, "$.next_token") is None
    assert extract_cursor({"next_token": False}, "$.next_token") is None
    assert extract_cursor({"next_token": True}, "$.next_token") is None
    assert extract_cursor({}, "$.next_token") is None
    with pytest.raises(ProgrammingError) as excinfo:
        extract_cursor({"next_token": {"foo": "bar"}}, "$.next_token")
    assert "string or integer" in str(excinfo.value)


def test_apply_cursor_query_param() -> None:
    """
    Test setting the cursor query parameter.
    """
    assert (
        apply_cursor_query_param("https://example.org/items", "page_token", "abc")
        == "https://example.org/items?page_token=abc"
    )
    assert (
        apply_cursor_query_param(
            "https://example.org/items?page_token=old",
            "page_token",
            "new",
        )
        == "https://example.org/items?page_token=new"
    )


def test_supports_strips_cursor_params(requests_mock: Mocker) -> None:
    """
    Test that ``supports`` does not send ``_s_cursor`` to the remote API.
    """
    supports = requests_mock.head(
        "https://example.org/data.json",
        headers={"content-type": "application/json"},
    )
    assert (
        GenericJSONAPI.supports(
            "https://example.org/data.json?_s_cursor=$.next_token"
            "&_s_cursor_param=cursor",
            fast=False,
            cache_expiration=-1,
        )
        is True
    )
    assert "_s_cursor" not in supports.last_request.url
    assert "_s_cursor_param" not in supports.last_request.url


def test_generic_json_cursor_path(requests_mock: Mocker) -> None:
    """
    Test walking pages via a JSON cursor sent as page_token.
    """
    base = "https://example.org/items"
    page2 = apply_cursor_query_param(base, "page_token", "abc")
    _mock_json_probe(requests_mock, base)
    requests_mock.get(
        base,
        json={"items": [{"id": 1}], "next_token": "abc"},
    )
    requests_mock.get(
        page2,
        json={"items": [{"id": 2}], "next_token": None},
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "cursor_path": "$.next_token",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert page2 in _data_get_urls(requests_mock)


def test_generic_json_cursor_custom_param(requests_mock: Mocker) -> None:
    """
    Test sending the cursor under a custom query parameter.
    """
    base = "https://example.org/items"
    page2 = apply_cursor_query_param(base, "cursor", "tok")
    _mock_json_probe(requests_mock, base)
    requests_mock.get(base, json={"items": [{"id": 1}], "cursor": "tok"})
    requests_mock.get(page2, json={"items": [{"id": 2}], "cursor": None})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "cursor_path": "$.cursor",
                "cursor_param": "cursor",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert page2 in _data_get_urls(requests_mock)


def test_generic_json_cursor_in_url(requests_mock: Mocker) -> None:
    """
    Test configuring cursor pagination via ``_s_cursor``.
    """
    base = "https://example.org/items"
    page2 = apply_cursor_query_param(base, "page_token", "abc")
    _mock_json_probe(requests_mock, base)
    requests_mock.get(base, json={"items": [{"id": 1}], "next_token": "abc"})
    requests_mock.get(page2, json={"items": [{"id": 2}], "next_token": None})

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    rows = list(
        cursor.execute(f'SELECT id FROM "{base}?_s_cursor=$.next_token#$.items[*]"'),
    )
    assert rows == [(1,), (2,)]
    for url in _data_get_urls(requests_mock):
        assert "_s_cursor" not in url


def test_generic_json_cursor_url_overrides_kwargs(requests_mock: Mocker) -> None:
    """
    Test that ``_s_cursor`` in the URL wins over adapter kwargs.
    """
    base = "https://example.org/items"
    page2 = apply_cursor_query_param(base, "page_token", "from-url")
    wrong = apply_cursor_query_param(base, "page_token", "from-kwargs")
    _mock_json_probe(requests_mock, base)
    requests_mock.get(
        base,
        json={"items": [{"id": 1}], "url_token": "from-url", "kw_token": "from-kwargs"},
    )
    requests_mock.get(page2, json={"items": [{"id": 2}], "url_token": None})
    requests_mock.get(wrong, json={"items": [{"id": 9}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "cursor_path": "$.kw_token",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(
        cursor.execute(f'SELECT id FROM "{base}?_s_cursor=$.url_token#$.items[*]"'),
    )
    assert rows == [(1,), (2,)]
    assert wrong not in _data_get_urls(requests_mock)


def test_generic_json_cursor_param_in_url(requests_mock: Mocker) -> None:
    """
    Test ``_s_cursor_param`` on the table URL.
    """
    base = "https://example.org/items"
    page2 = apply_cursor_query_param(base, "after", "abc")
    _mock_json_probe(requests_mock, base)
    requests_mock.get(base, json={"items": [{"id": 1}], "next_token": "abc"})
    requests_mock.get(page2, json={"items": [{"id": 2}], "next_token": None})

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()
    table = f"{base}?_s_cursor=$.next_token&_s_cursor_param=after#$.items[*]"
    rows = list(cursor.execute(f'SELECT id FROM "{table}"'))
    assert rows == [(1,), (2,)]
    assert page2 in _data_get_urls(requests_mock)


def test_generic_json_json_next_beats_cursor(requests_mock: Mocker) -> None:
    """
    Test that a JSON next URL is used instead of a cursor.
    """
    base = "https://example.org/items"
    nxt = "https://example.org/items?cursor=abc"
    token_url = apply_cursor_query_param(base, "page_token", "tok")
    _mock_json_probe(requests_mock, base)
    requests_mock.get(
        base,
        json={"items": [{"id": 1}], "next_page": nxt, "next_token": "tok"},
    )
    requests_mock.get(nxt, json={"items": [{"id": 2}], "next_page": None})
    requests_mock.get(token_url, json={"items": [{"id": 9}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "cursor_path": "$.next_token",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert token_url not in _data_get_urls(requests_mock)


def test_generic_json_cursor_beats_page_param(requests_mock: Mocker) -> None:
    """
    Test that a cursor is used instead of incrementing page.
    """
    base = "https://example.org/items"
    token_url = apply_cursor_query_param(base, "page_token", "abc")
    page_numbered = apply_page_query_params(base, "page", 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(
        base,
        json={"items": [{"id": 1}], "next_token": "abc"},
    )
    requests_mock.get(token_url, json={"items": [{"id": 2}], "next_token": None})
    requests_mock.get(page_numbered, json={"items": [{"id": 9}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "cursor_path": "$.next_token",
                "page_param": "page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert page_numbered not in _data_get_urls(requests_mock)


def test_generic_json_limit_stops_cursor(requests_mock: Mocker) -> None:
    """
    Test that LIMIT does not fetch the next cursor page.
    """
    base = "https://example.org/items"
    page2 = apply_cursor_query_param(base, "page_token", "abc")
    _mock_json_probe(requests_mock, base)
    requests_mock.get(base, json={"items": [{"id": 1}], "next_token": "abc"})
    requests_mock.get(page2, json={"items": [{"id": 2}], "next_token": None})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "cursor_path": "$.next_token",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]" LIMIT 1'))
    assert rows == [(1,)]
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_json_cursor_max_pages(requests_mock: Mocker) -> None:
    """
    Test that cursor pagination honors max_pages.
    """
    base = "https://example.org/items"
    page2 = apply_cursor_query_param(base, "page_token", "a")
    page3 = apply_cursor_query_param(base, "page_token", "b")
    _mock_json_probe(requests_mock, base)
    requests_mock.get(base, json={"items": [{"id": 1}], "next_token": "a"})
    requests_mock.get(page2, json={"items": [{"id": 2}], "next_token": "b"})
    requests_mock.get(page3, json={"items": [{"id": 3}], "next_token": "c"})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "cursor_path": "$.next_token",
                "max_pages": 2,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert page3 not in _data_get_urls(requests_mock)


def test_generic_json_cursor_cycle(requests_mock: Mocker) -> None:
    """
    Test that a repeating cursor raises an error.
    """
    base = "https://example.org/items"
    page2 = apply_cursor_query_param(base, "page_token", "loop")
    _mock_json_probe(requests_mock, base)
    requests_mock.get(base, json={"items": [{"id": 1}], "next_token": "loop"})
    requests_mock.get(page2, json={"items": [{"id": 2}], "next_token": "loop"})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "cursor_path": "$.next_token",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    with pytest.raises(ProgrammingError) as excinfo:
        list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert "cycle" in str(excinfo.value).lower()


def test_generic_json_schema_does_not_follow_cursor(requests_mock: Mocker) -> None:
    """
    Test that schema discovery does not follow a cursor.
    """
    base = "https://example.org/items"
    page2 = apply_cursor_query_param(base, "page_token", "abc")
    _mock_json_probe(requests_mock, base)
    requests_mock.get(base, json={"items": [{"id": 1}], "next_token": "abc"})
    requests_mock.get(page2, json={"items": [{"id": 2}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "cursor_path": "$.next_token",
                "cache_expiration": -1,
            },
        },
    )
    connection.cursor().execute(f'SELECT 1 FROM "{base}#$.items[*]" LIMIT 0')
    assert page2 not in _data_get_urls(requests_mock)


def test_apply_offset_query_params() -> None:
    """
    Test adding offset and limit query parameters.
    """
    assert (
        apply_offset_query_params("https://example.org/items", "offset", 0)
        == "https://example.org/items?offset=0"
    )
    assert (
        apply_offset_query_params(
            "https://example.org/items?foo=bar",
            "offset",
            0,
            "limit",
            50,
        )
        == "https://example.org/items?foo=bar&offset=0&limit=50"
    )
    assert (
        apply_offset_query_params("https://example.org/items?offset=10", "offset", 0)
        == "https://example.org/items?offset=10"
    )


def test_increment_offset_url() -> None:
    """
    Test incrementing the offset query parameter.
    """
    assert (
        increment_offset_url("https://example.org/items?offset=0", "offset", 0, 50)
        == "https://example.org/items?offset=50"
    )
    assert (
        increment_offset_url("https://example.org/items", "offset", 0, 50)
        == "https://example.org/items?offset=50"
    )
    assert (
        increment_offset_url("https://example.org/items?offset=abc", "offset", 0, 50)
        == "https://example.org/items?offset=50"
    )
    assert (
        increment_offset_url(
            "https://example.org/items?offset=0&limit=50",
            "offset",
            0,
            50,
        )
        == "https://example.org/items?offset=50&limit=50"
    )


def test_supports_strips_offset_params(requests_mock: Mocker) -> None:
    """
    Test that ``supports`` does not send ``_s_offset`` to the remote API.
    """
    supports = requests_mock.head(
        "https://example.org/data.json",
        headers={"content-type": "application/json"},
    )
    assert (
        GenericJSONAPI.supports(
            "https://example.org/data.json?_s_offset=offset&_s_limit=limit"
            "&_s_page_size=50",
            fast=False,
            cache_expiration=-1,
        )
        is True
    )
    assert "_s_offset" not in supports.last_request.url
    assert "_s_limit" not in supports.last_request.url
    assert "_s_page_size" not in supports.last_request.url


def test_generic_json_offset_param(requests_mock: Mocker) -> None:
    """
    Test walking pages by incrementing an offset query parameter.
    """
    base = "https://example.org/items"
    page1 = apply_offset_query_params(base, "offset", 0)
    page2 = increment_offset_url(page1, "offset", 0, 1)
    page3 = increment_offset_url(page2, "offset", 0, 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": [{"id": 2}]})
    requests_mock.get(page3, json={"items": []})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "offset_param": "offset",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert page3 in _data_get_urls(requests_mock)


def test_generic_json_offset_with_limit_param(requests_mock: Mocker) -> None:
    """
    Test offset pagination that also sends a limit / page size.
    """
    base = "https://example.org/items"
    page1 = apply_offset_query_params(base, "offset", 0, "limit", 2)
    page2 = increment_offset_url(page1, "offset", 0, 2)
    page3 = increment_offset_url(page2, "offset", 0, 2)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}, {"id": 2}]})
    requests_mock.get(page2, json={"items": [{"id": 3}]})
    requests_mock.get(page3, json={"items": [{"id": 9}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "offset_param": "offset",
                "limit_param": "limit",
                "per_page": 2,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,), (3,)]
    assert page3 not in _data_get_urls(requests_mock)


def test_generic_json_offset_in_url(requests_mock: Mocker) -> None:
    """
    Test configuring offset pagination via ``_s_offset``.
    """
    base = "https://example.org/items"
    page1 = apply_offset_query_params(base, "offset", 0)
    page2 = increment_offset_url(page1, "offset", 0, 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": []})

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    rows = list(
        cursor.execute(f'SELECT id FROM "{base}?_s_offset=offset#$.items[*]"'),
    )
    assert rows == [(1,)]
    for url in _data_get_urls(requests_mock):
        assert "_s_offset" not in url


def test_generic_json_offset_url_overrides_kwargs(requests_mock: Mocker) -> None:
    """
    Test that ``_s_offset`` in the URL wins over adapter kwargs.
    """
    base = "https://example.org/items"
    from_url = apply_offset_query_params(base, "offset", 0)
    from_kwargs = apply_offset_query_params(base, "skip", 0)
    page2 = increment_offset_url(from_url, "offset", 0, 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(from_url, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": []})
    requests_mock.get(from_kwargs, json={"items": [{"id": 9}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "offset_param": "skip",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(
        cursor.execute(f'SELECT id FROM "{base}?_s_offset=offset#$.items[*]"'),
    )
    assert rows == [(1,)]
    assert from_kwargs not in _data_get_urls(requests_mock)


def test_generic_json_limit_param_in_url(requests_mock: Mocker) -> None:
    """
    Test ``_s_limit`` and ``_s_page_size`` on the table URL.
    """
    base = "https://example.org/items"
    page1 = apply_offset_query_params(base, "offset", 0, "limit", 25)
    page2 = increment_offset_url(page1, "offset", 0, 25)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": [{"id": 9}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericjsonapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()
    table = f"{base}?_s_offset=offset&_s_limit=limit&_s_page_size=25#$.items[*]"
    rows = list(cursor.execute(f'SELECT id FROM "{table}"'))
    assert rows == [(1,)]
    for url in _data_get_urls(requests_mock):
        assert "_s_offset" not in url
        assert "_s_limit" not in url
        assert "_s_page_size" not in url
    assert page1 in _data_get_urls(requests_mock)
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_json_first_offset(requests_mock: Mocker) -> None:
    """
    Test starting offset pagination at a custom first_offset.
    """
    base = "https://example.org/items"
    page1 = apply_offset_query_params(base, "offset", 10)
    page2 = increment_offset_url(page1, "offset", 10, 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": []})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "offset_param": "offset",
                "first_offset": 10,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,)]
    assert page1 in _data_get_urls(requests_mock)


def test_generic_json_json_next_beats_offset(requests_mock: Mocker) -> None:
    """
    Test that a JSON next URL is preferred over incrementing offset.
    """
    base = "https://example.org/items"
    page1 = apply_offset_query_params(base, "offset", 0)
    page2 = increment_offset_url(page1, "offset", 0, 1)
    nxt = "https://example.org/items?cursor=abc"
    _mock_json_probe(requests_mock, base)
    requests_mock.get(
        page1,
        json={"items": [{"id": 1}], "next_page": nxt},
    )
    requests_mock.get(nxt, json={"items": [{"id": 2}], "next_page": None})
    requests_mock.get(page2, json={"items": [{"id": 9}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "next_page_path": "$.next_page",
                "offset_param": "offset",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_json_cursor_beats_offset(requests_mock: Mocker) -> None:
    """
    Test that a cursor is used instead of incrementing offset.
    """
    base = "https://example.org/items"
    token_url = apply_cursor_query_param(base, "page_token", "abc")
    offset_url = apply_offset_query_params(base, "offset", 0)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(
        base,
        json={"items": [{"id": 1}], "next_token": "abc"},
    )
    requests_mock.get(token_url, json={"items": [{"id": 2}], "next_token": None})
    requests_mock.get(offset_url, json={"items": [{"id": 9}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "cursor_path": "$.next_token",
                "offset_param": "offset",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert offset_url not in _data_get_urls(requests_mock)


def test_generic_json_page_param_beats_offset(requests_mock: Mocker) -> None:
    """
    Test that incrementing page is used instead of incrementing offset.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1)
    page2 = increment_page_url(page1, "page", 1)
    offset1 = apply_offset_query_params(base, "offset", 0)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": []})
    requests_mock.get(offset1, json={"items": [{"id": 9}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "page_param": "page",
                "offset_param": "offset",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,)]
    assert offset1 not in _data_get_urls(requests_mock)


def test_generic_json_limit_stops_offset(requests_mock: Mocker) -> None:
    """
    Test that LIMIT does not fetch the next offset page.
    """
    base = "https://example.org/items"
    page1 = apply_offset_query_params(base, "offset", 0)
    page2 = increment_offset_url(page1, "offset", 0, 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": [{"id": 2}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "offset_param": "offset",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]" LIMIT 1'))
    assert rows == [(1,)]
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_json_offset_max_pages(requests_mock: Mocker) -> None:
    """
    Test that offset pagination honors max_pages.
    """
    base = "https://example.org/items"
    page1 = apply_offset_query_params(base, "offset", 0)
    page2 = increment_offset_url(page1, "offset", 0, 1)
    page3 = increment_offset_url(page2, "offset", 0, 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": [{"id": 2}]})
    requests_mock.get(page3, json={"items": [{"id": 3}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "offset_param": "offset",
                "max_pages": 2,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == [(1,), (2,)]
    assert page3 not in _data_get_urls(requests_mock)


def test_generic_json_offset_stops_on_empty_first_page(
    requests_mock: Mocker,
) -> None:
    """
    Test that an empty first page does not increment the offset.
    """
    base = "https://example.org/items"
    page1 = apply_offset_query_params(base, "offset", 0)
    page2 = increment_offset_url(page1, "offset", 0, 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(
        page1,
        [
            {"json": {"items": [{"id": 1}]}},
            {"json": {"items": []}},
        ],
    )
    requests_mock.get(page2, json={"items": [{"id": 2}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "offset_param": "offset",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()

    rows = list(cursor.execute(f'SELECT id FROM "{base}#$.items[*]"'))
    assert rows == []
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_json_schema_does_not_increment_offset(
    requests_mock: Mocker,
) -> None:
    """
    Test that schema discovery does not fetch extra offset pages.
    """
    base = "https://example.org/items"
    page1 = apply_offset_query_params(base, "offset", 0)
    page2 = increment_offset_url(page1, "offset", 0, 1)
    _mock_json_probe(requests_mock, base)
    requests_mock.get(page1, json={"items": [{"id": 1}]})
    requests_mock.get(page2, json={"items": [{"id": 2}]})

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericjsonapi": {
                "offset_param": "offset",
                "cache_expiration": -1,
            },
        },
    )
    connection.cursor().execute(f'SELECT 1 FROM "{base}#$.items[*]" LIMIT 0')
    assert page2 not in _data_get_urls(requests_mock)
