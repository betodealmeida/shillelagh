"""
A simple example showing the Pandas adapter.
"""

import pandas as pd

from shillelagh.backends.apsw.db import connect

if __name__ == "__main__":
    connection = connect(":memory:")
    cursor = connection.cursor()

    mydf = pd.DataFrame({"a": [1, 2, 3]})

    sql = "SELECT SUM(a) FROM mydf"
    for row in cursor.execute(sql):
        print(row)

    sql = "UPDATE mydf SET a = a + 1"
    cursor.execute(sql)

    sql = "SELECT SUM(a) FROM mydf"
    for row in cursor.execute(sql):
        print(row)

    sql = "SELECT * FROM mydf LIMIT 2 OFFSET 1"
    for row in cursor.execute(sql):
        print(row)

    emptydf = pd.DataFrame({"a": []})
    sql = "SELECT * from emptydf WHERE a = 'test'"
    for row in cursor.execute(sql):
        print(row)
