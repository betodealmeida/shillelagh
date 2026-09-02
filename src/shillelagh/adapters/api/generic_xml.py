"""
An adapter for fetching XML data.
"""

import xml.etree.ElementTree as ET
from collections.abc import Iterator
from typing import Any, Optional

from defusedxml import ElementTree as DET
from yarl import URL

from shillelagh.adapters.api.generic_json import (
    NEXT_URL_OBJECT_KEYS,
    GenericJSONAPI,
    normalize_row,
)
from shillelagh.exceptions import ProgrammingError


def element_to_dict(element: ET.Element) -> Any:
    """
    Convert XML element to a dictionary, recursively.

    This uses a super simple algorithm that focuses on text and ignores attributes.
    """
    if element.text and element.text.strip():
        return element.text.strip()

    result: dict[str, Any] = {}
    for child in element:
        child_data = element_to_dict(child)
        if child.tag in result:
            # Convert to a list if multiple elements with the same tag exist
            if not isinstance(result[child.tag], list):
                result[child.tag] = [result[child.tag], child_data]
            else:
                result[child.tag].append(child_data)
        else:
            result.update({child.tag: child_data})

    return result


def xml_path_text(root: ET.Element, path: str) -> Optional[str]:
    """
    Return the text (or href/url/uri attribute) at an XPath.
    """
    matches = root.findall(path)
    if not matches:
        return None

    element = matches[0]
    text = element.text.strip() if element.text else ""
    if text:
        return text
    for key in NEXT_URL_OBJECT_KEYS:
        candidate = element.get(key)
        if candidate:
            return candidate
    return None


def resolve_next_xml_url(
    current_url: str,
    root: ET.Element,
    next_page_path: str,
) -> Optional[str]:
    """
    Extract the next page URL from an XML payload.

    Relative URLs are resolved against ``current_url``. A missing path,
    empty text, or an element without href/url/uri mean there is no next
    page.
    """
    value = xml_path_text(root, next_page_path)
    if value is None:
        return None
    return str(URL(current_url).join(URL(value)))


class GenericXMLAPI(GenericJSONAPI):
    """
    An adapter for fetching XML data.
    """

    safe = True

    supports_limit = False
    supports_offset = False
    supports_limit_hint = True
    supports_requested_columns = True

    content_type = "xml"  # works with text/xml and application/xml
    default_path = "*"
    cache_name = "generic_xml_cache"

    def _fetch_payload(self, url: str) -> tuple[Any, Any]:
        response = self._request(url)
        payload = response.content.decode("utf-8")
        if not response.ok:
            raise ProgrammingError(f"Error: {payload}")
        return DET.fromstring(payload), response

    def _rows_from_payload(
        self,
        payload: Any,
        requested_columns: Optional[set[str]],
    ) -> Iterator[dict[str, Any]]:
        for element in payload.findall(self.path):
            row = normalize_row(element_to_dict(element))
            yield {
                k: v
                for k, v in row.items()
                if requested_columns is None or k in requested_columns
            }

    def _resolve_next_url(self, current_url: str, payload: Any) -> Optional[str]:
        if not self.next_page_path:
            return None
        return resolve_next_xml_url(current_url, payload, self.next_page_path)

    def _extract_cursor(self, payload: Any) -> Optional[str]:
        if not self.cursor_path:
            return None
        return xml_path_text(payload, self.cursor_path)
