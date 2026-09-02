"""
Test the generic XML adapter.
"""

# pylint: disable=protected-access

import re
import xml.etree.ElementTree as ET
from typing import Optional

import pytest
from pytest_mock import MockerFixture
from requests_mock.mocker import Mocker
from yarl import URL

from shillelagh.adapters.api.generic_json import (
    apply_cursor_query_param,
    apply_offset_query_params,
    apply_page_query_params,
    increment_offset_url,
    increment_page_url,
)
from shillelagh.adapters.api.generic_xml import (
    GenericXMLAPI,
    element_to_dict,
    resolve_next_xml_url,
    xml_path_text,
)
from shillelagh.backends.apsw.db import connect
from shillelagh.exceptions import ProgrammingError

baseurl = URL("https://api.congress.gov/v3/bill/118")


def test_element_to_dict() -> None:
    """
    Test XML to dict conversion.
    """
    xmlstr = """<?xml version="1.0" encoding="utf-8"?>
<root>
  <context attribute="value">introduction</context>
  <greetings>
    <greeting>hi</greeting>
    <greeting>fala aí</greeting>
    <greeting>hola</greeting>
  </greetings>
</root>
    """
    root = ET.fromstring(xmlstr)
    assert element_to_dict(root) == {
        "context": "introduction",
        "greetings": {"greeting": ["hi", "fala aí", "hola"]},
    }


def test_generic_xml(requests_mock: Mocker) -> None:
    """
    Test a simple query.
    """
    # for datassette
    requests_mock.get(re.compile(".*-/versions.json.*"), status_code=404)

    params = {
        "format": "Xml",
        "offset": 0,
        "limit": 2,
        "api_key": "SECRET",
    }
    url = (baseurl % params).with_fragment(".//bill")
    requests_mock.head(str(url), headers={"content-type": "application/xml"})
    requests_mock.get(
        str(url),
        text="""<?xml version="1.0" encoding="utf-8"?>
<api-root>
   <bills>
      <bill>
         <congress>
            118
         </congress>
         <type>
            SRES
         </type>
         <originChamber>
            Senate
         </originChamber>
         <originChamberCode>
            S
         </originChamberCode>
         <number>
            416
         </number>
         <url>
            https://api.congress.gov/v3/bill/118/sres/416?format=xml
         </url>
         <title>
            A resolution to authorize testimony and representation in United States v. Sullivan.
         </title>
         <updateDateIncludingText>
            2023-10-19T12:43:41Z
         </updateDateIncludingText>
         <latestAction>
            <actionDate>
               2023-10-18
            </actionDate>
            <text>
               Submitted in the Senate, considered, and agreed to without amendment and with a preamble by Unanimous Consent. (consideration: CR S5082-5083; text: CR S5091)
            </text>
         </latestAction>
         <updateDate>
            2023-10-19
         </updateDate>
      </bill>
      <bill>
         <congress>
            118
         </congress>
         <type>
            SRES
         </type>
         <originChamber>
            Senate
         </originChamber>
         <originChamberCode>
            S
         </originChamberCode>
         <number>
            415
         </number>
         <url>
            https://api.congress.gov/v3/bill/118/sres/415?format=xml
         </url>
         <title>
            A resolution to authorize testimony and representation in United States v. Samsel.
         </title>
         <updateDateIncludingText>
            2023-10-19T12:43:40Z
         </updateDateIncludingText>
         <latestAction>
            <actionDate>
               2023-10-18
            </actionDate>
            <text>
               Submitted in the Senate, considered, and agreed to without amendment and with a preamble by Unanimous Consent. (consideration: CR S5082-5083; text: CR S5091)
            </text>
         </latestAction>
         <updateDate>
            2023-10-19
         </updateDate>
      </bill>
   </bills>
   <pagination>
      <count>
         10503
      </count>
      <next>
         https://api.congress.gov/v3/bill/118?offset=2&amp;limit=2&amp;format=xml
      </next>
   </pagination>
   <request>
      <congress>
         118
      </congress>
      <contentType>
         application/xml
      </contentType>
      <format>
         xml
      </format>
   </request>
</api-root>""",
    )

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericxmlapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()

    sql = f'SELECT congress, type, latestAction FROM "{url}"'
    rows = list(cursor.execute(sql))
    assert rows == [
        (
            "118",
            "SRES",
            '{"actionDate": "2023-10-18", "text": "Submitted in the Senate, considered, '
            "and agreed to without amendment and with a preamble by Unanimous Consent. "
            '(consideration: CR S5082-5083; text: CR S5091)"}',
        ),
        (
            "118",
            "SRES",
            '{"actionDate": "2023-10-18", "text": "Submitted in the Senate, considered, '
            "and agreed to without amendment and with a preamble by Unanimous Consent. "
            '(consideration: CR S5082-5083; text: CR S5091)"}',
        ),
    ]

    requests_mock.get(
        str(url),
        text="Something went wrong",
        status_code=500,
    )
    with pytest.raises(ProgrammingError) as excinfo:
        list(cursor.execute(sql))
    assert str(excinfo.value) == "Error: Something went wrong"


def _mock_xml_probe(requests_mock: Mocker, url: str) -> None:
    """
    Mock adapter discovery probes (Datasette, content-type HEAD).
    """
    requests_mock.get(re.compile(".*-/versions.json.*"), status_code=404)
    requests_mock.head(url, headers={"content-type": "application/xml"})


def _data_get_urls(requests_mock: Mocker) -> list[str]:
    """
    Return XML GET URLs, ignoring adapter discovery probes.
    """
    return [
        request.url
        for request in requests_mock.request_history
        if request.method == "GET" and "/-/versions.json" not in request.url
    ]


def _items_xml(
    *ids: int,
    next_url: Optional[str] = None,
    next_href: Optional[str] = None,
    token: Optional[str] = None,
    include_token: bool = False,
) -> str:
    """
    Build a small paginated XML document.
    """
    items = "".join(f"<item><id>{item_id}</id></item>" for item_id in ids)
    extra = ""
    if next_url is not None:
        extra += f"<next>{next_url}</next>"
    if next_href is not None:
        extra += f'<link href="{next_href}"/>'
    if include_token:
        extra += (
            "<next_token/>" if token is None else f"<next_token>{token}</next_token>"
        )
    return f'<?xml version="1.0"?><root><items>{items}</items>{extra}</root>'


def test_xml_path_text() -> None:
    """
    Test extracting text or link attributes from XML.
    """
    root = ET.fromstring(
        "<root><next>https://example.org/p2</next><empty>  </empty>"
        '<link href="https://example.org/p3"/><blank/></root>',
    )
    assert xml_path_text(root, ".//next") == "https://example.org/p2"
    assert xml_path_text(root, ".//missing") is None
    assert xml_path_text(root, ".//link") == "https://example.org/p3"
    assert xml_path_text(root, ".//empty") is None
    assert xml_path_text(root, ".//blank") is None
    assert (
        xml_path_text(
            ET.fromstring("<root><next>a</next><next>b</next></root>"),
            ".//next",
        )
        == "a"
    )


def test_resolve_next_xml_url() -> None:
    """
    Test extracting and resolving the next page URL from XML.
    """
    current = "https://example.org/items?page=1"
    root = ET.fromstring("<root><next>https://example.org/items?page=2</next></root>")
    assert (
        resolve_next_xml_url(current, root, ".//next")
        == "https://example.org/items?page=2"
    )
    relative = ET.fromstring("<root><next>/items?page=2</next></root>")
    assert (
        resolve_next_xml_url(current, relative, ".//next")
        == "https://example.org/items?page=2"
    )
    assert resolve_next_xml_url(current, ET.fromstring("<root/>"), ".//next") is None


def test_xml_resolve_helpers_without_paths() -> None:
    """
    Test next/cursor helpers when no path is configured.
    """
    adapter = GenericXMLAPI.__new__(GenericXMLAPI)
    adapter.next_page_path = None
    adapter.cursor_path = None
    root = ET.fromstring("<root/>")
    assert adapter._resolve_next_url("https://example.org/", root) is None
    assert adapter._extract_cursor(root) is None


def test_generic_xml_next_page_path(requests_mock: Mocker) -> None:
    """
    Test walking XML pages via an XPath next URL.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_xml_probe(requests_mock, page1)
    requests_mock.get(page1, text=_items_xml(1, next_url=page2))
    requests_mock.get(page2, text=_items_xml(2))

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericxmlapi": {
                "next_page_path": ".//next",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()
    rows = list(cursor.execute(f'SELECT id FROM "{page1}#.//item"'))
    assert rows == [("1",), ("2",)]
    assert page2 in _data_get_urls(requests_mock)


def test_generic_xml_next_page_in_url(requests_mock: Mocker) -> None:
    """
    Test configuring XML next-page pagination via ``_s_next``.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_xml_probe(requests_mock, page1)
    requests_mock.get(page1, text=_items_xml(1, next_url=page2))
    requests_mock.get(page2, text=_items_xml(2))

    connection = connect(
        ":memory:",
        adapter_kwargs={"genericxmlapi": {"cache_expiration": -1}},
    )
    cursor = connection.cursor()
    rows = list(
        cursor.execute(f'SELECT id FROM "{page1}?_s_next=.//next#.//item"'),
    )
    assert rows == [("1",), ("2",)]
    for url in _data_get_urls(requests_mock):
        assert "_s_next" not in url


def test_generic_xml_next_href_attribute(requests_mock: Mocker) -> None:
    """
    Test following a next URL stored in an href attribute.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_xml_probe(requests_mock, page1)
    requests_mock.get(page1, text=_items_xml(1, next_href=page2))
    requests_mock.get(page2, text=_items_xml(2))

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericxmlapi": {
                "next_page_path": ".//link",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()
    rows = list(cursor.execute(f'SELECT id FROM "{page1}#.//item"'))
    assert rows == [("1",), ("2",)]


def test_generic_xml_schema_does_not_follow_next_page(
    requests_mock: Mocker,
) -> None:
    """
    Test that XML column discovery only fetches the first page.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_xml_probe(requests_mock, page1)
    requests_mock.get(page1, text=_items_xml(1, next_url=page2))
    requests_mock.get(page2, text=_items_xml(2))

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericxmlapi": {
                "next_page_path": ".//next",
                "cache_expiration": -1,
            },
        },
    )
    connection.cursor().execute(f'SELECT 1 FROM "{page1}#.//item" LIMIT 0')
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_xml_next_page_cycle(requests_mock: Mocker) -> None:
    """
    Test that an XML pagination cycle raises an error.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_xml_probe(requests_mock, page1)
    requests_mock.get(page1, text=_items_xml(1, next_url=page2))
    requests_mock.get(page2, text=_items_xml(2, next_url=page1))

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericxmlapi": {
                "next_page_path": ".//next",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()
    with pytest.raises(ProgrammingError) as excinfo:
        list(cursor.execute(f'SELECT id FROM "{page1}#.//item"'))
    assert "Pagination cycle detected" in str(excinfo.value)


def test_generic_xml_max_pages(
    requests_mock: Mocker,
    mocker: MockerFixture,
) -> None:
    """
    Test that XML pagination stops with partial results when max_pages is hit.
    """
    warning = mocker.patch("shillelagh.adapters.api.generic_json._logger.warning")
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    page3 = "https://example.org/items?page=3"
    _mock_xml_probe(requests_mock, page1)
    requests_mock.get(page1, text=_items_xml(1, next_url=page2))
    requests_mock.get(page2, text=_items_xml(2, next_url=page3))
    requests_mock.get(page3, text=_items_xml(3))

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericxmlapi": {
                "next_page_path": ".//next",
                "max_pages": 2,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()
    rows = list(cursor.execute(f'SELECT id FROM "{page1}#.//item"'))
    assert rows == [("1",), ("2",)]
    assert page3 not in _data_get_urls(requests_mock)
    warning.assert_called_once_with(
        "Stopping pagination after %s pages; more data may exist at %s",
        2,
        page3,
    )


def test_generic_xml_limit_stops_next_page(requests_mock: Mocker) -> None:
    """
    Test that LIMIT does not fetch the next XML page.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_xml_probe(requests_mock, page1)
    requests_mock.get(page1, text=_items_xml(1, next_url=page2))
    requests_mock.get(page2, text=_items_xml(2))

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericxmlapi": {
                "next_page_path": ".//next",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()
    rows = list(cursor.execute(f'SELECT id FROM "{page1}#.//item" LIMIT 1'))
    assert rows == [("1",)]
    assert page2 not in _data_get_urls(requests_mock)


def test_generic_xml_link_header(requests_mock: Mocker) -> None:
    """
    Test following Link: rel=next on XML responses.
    """
    page1 = "https://example.org/items"
    page2 = "https://example.org/items?page=2"
    _mock_xml_probe(requests_mock, page1)
    requests_mock.get(
        page1,
        text=_items_xml(1),
        headers={"Link": f'<{page2}>; rel="next"'},
    )
    requests_mock.get(page2, text=_items_xml(2))

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericxmlapi": {
                "follow_link_header": True,
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()
    rows = list(cursor.execute(f'SELECT id FROM "{page1}#.//item"'))
    assert rows == [("1",), ("2",)]


def test_generic_xml_page_param(requests_mock: Mocker) -> None:
    """
    Test walking XML pages via a page query parameter.
    """
    base = "https://example.org/items"
    page1 = apply_page_query_params(base, "page", 1)
    page2 = increment_page_url(page1, "page", 1)
    page3 = increment_page_url(page2, "page", 1)
    _mock_xml_probe(requests_mock, base)
    requests_mock.get(page1, text=_items_xml(1))
    requests_mock.get(page2, text=_items_xml(2))
    requests_mock.get(page3, text=_items_xml())

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericxmlapi": {
                "page_param": "page",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()
    rows = list(cursor.execute(f'SELECT id FROM "{base}#.//item"'))
    assert rows == [("1",), ("2",)]
    assert page3 in _data_get_urls(requests_mock)


def test_generic_xml_cursor_path(requests_mock: Mocker) -> None:
    """
    Test walking XML pages via a cursor in the body.
    """
    base = "https://example.org/items"
    page2 = apply_cursor_query_param(base, "page_token", "abc")
    _mock_xml_probe(requests_mock, base)
    requests_mock.get(base, text=_items_xml(1, token="abc", include_token=True))
    requests_mock.get(page2, text=_items_xml(2, token=None, include_token=True))

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericxmlapi": {
                "cursor_path": ".//next_token",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()
    rows = list(cursor.execute(f'SELECT id FROM "{base}#.//item"'))
    assert rows == [("1",), ("2",)]
    assert page2 in _data_get_urls(requests_mock)


def test_generic_xml_offset_param(requests_mock: Mocker) -> None:
    """
    Test walking XML pages by incrementing an offset query parameter.
    """
    base = "https://example.org/items"
    page1 = apply_offset_query_params(base, "offset", 0)
    page2 = increment_offset_url(page1, "offset", 0, 1)
    page3 = increment_offset_url(page2, "offset", 0, 1)
    _mock_xml_probe(requests_mock, base)
    requests_mock.get(page1, text=_items_xml(1))
    requests_mock.get(page2, text=_items_xml(2))
    requests_mock.get(page3, text=_items_xml())

    connection = connect(
        ":memory:",
        adapter_kwargs={
            "genericxmlapi": {
                "offset_param": "offset",
                "cache_expiration": -1,
            },
        },
    )
    cursor = connection.cursor()
    rows = list(cursor.execute(f'SELECT id FROM "{base}#.//item"'))
    assert rows == [("1",), ("2",)]
    assert page3 in _data_get_urls(requests_mock)
