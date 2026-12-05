"""
A simple example showing the generic JSON.

In this example, the JSON response looks like this:

    {
      "query": "facebook",
      "match": "contains",
      "days": 7,
      "since": "2026-11-29",
      "tld": "com",
      "results": [
        {
          "domain": "facebook247.com",
          "tld": "com",
          "added_on": "2026-12-05"
        },
        {
          "domain": "mallfacebook.com",
          "tld": "com",
          "added_on": "2026-12-05"
        },
        ...
      ],
      "count": 100,
      "truncated": true
    }

To get the actual data we need to specify the following JSONPath expression:

    $.results[*]

"""

from shillelagh.backends.apsw.db import connect

if __name__ == "__main__":
    connection = connect(":memory:")
    cursor = connection.cursor()

    SQL = """
    SELECT domain, added_on FROM
    "https://netapi.com/api-json/?method=search-new&q=facebook&tld=com&days=7&limit=100#$.results[*]"
    WHERE domain LIKE 'facebook%'
    ORDER BY domain DESC
    LIMIT 2
    """
    for row in cursor.execute(SQL):
        print(row)
