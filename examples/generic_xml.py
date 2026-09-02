"""
A simple example showing the generic XML.

To follow ``<pagination><next>`` across responses, pass
``next_page_path=".//pagination/next"`` in ``adapter_kwargs`` (XPath,
not JSONPath). The same page / cursor / offset options as generic JSON
are available. Do not enable pagination on this live query: the
collection has thousands of bills.
"""

import sys

from shillelagh.backends.apsw.db import connect

if __name__ == "__main__":
    API_KEY = sys.argv[1]

    connection = connect(":memory:")
    cursor = connection.cursor()

    SQL = f"""
    SELECT congress, type, latestAction FROM
    "https://api.congress.gov/v3/bill/118?format=xml&offset=0&limit=2&api_key={API_KEY}#.//bill"
    """
    for row in cursor.execute(SQL):
        print(row)
