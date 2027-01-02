"""Fill a fixture table in one statement. An INSERT per row, or one with every row spelled out in its text, took
most of the slow tests' time."""


def insert_rows(con, table, rows):
    """Insert `rows` (tuples in the table's column order) into `table`, keeping their order: one list per column,
    unnested side by side."""
    if rows:
        types = [col[1] for col in con.execute(f"DESCRIBE {table}").fetchall()]
        con.execute(f"INSERT INTO {table} SELECT {', '.join(f'unnest(?::{t}[])' for t in types)}",
                    [list(col) for col in zip(*rows, strict=True)])
