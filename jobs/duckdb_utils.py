"""Shared DuckDB settings for reading/writing the S3 lake."""
import os


def sql_str(value):
    return "'" + str(value).replace("'", "''") + "'"


def s3_config_statements(endpoint, access_key, secret_key):
    host = (
        endpoint.replace("https://", "", 1)
        .replace("http://", "", 1)
        .rstrip("/")
    )
    ssl = "true" if endpoint.startswith("https://") else "false"
    return [
        f"SET s3_endpoint={sql_str(host)}",
        f"SET s3_use_ssl={ssl}",
        "SET s3_url_style='path'",
        f"SET s3_access_key_id={sql_str(access_key)}",
        f"SET s3_secret_access_key={sql_str(secret_key)}",
    ]


def configure_duckdb(
    con,
    endpoint,
    access_key,
    secret_key,
    memory_limit="128MB",
    temp_directory=None,
):
    con.execute("SET threads=1")
    con.execute("SET preserve_insertion_order=false")
    con.execute(f"SET memory_limit={sql_str(memory_limit)}")
    if temp_directory:
        os.makedirs(temp_directory, exist_ok=True)
        con.execute(f"SET temp_directory={sql_str(temp_directory)}")
    for stmt in s3_config_statements(endpoint, access_key, secret_key):
        con.execute(stmt)
    con.execute("LOAD httpfs")


def insert_rows(con, table, columns, rows, chunk_size=1000):
    cols = ", ".join(columns)
    for i in range(0, len(rows), chunk_size):
        block = rows[i:i + chunk_size]
        if not block:
            continue
        placeholders = ", ".join(
            ["(" + ", ".join(["?"] * len(columns)) + ")"] * len(block)
        )
        con.execute(
            f"INSERT INTO {table} ({cols}) VALUES {placeholders}",
            [value for row in block for value in row],
        )
