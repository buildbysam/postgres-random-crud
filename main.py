import logging
import os
import random
import signal
import string
import threading
import time

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import psycopg2
from psycopg2 import sql
from dotenv import load_dotenv


load_dotenv()


# configuration

MIN_DELAY_MS = int(os.getenv("MIN_DELAY_MS", 100))
MAX_DELAY_MS = int(os.getenv("MAX_DELAY_MS", 1000))

MIN_TABLES = int(os.getenv("MIN_TABLES", 3))
MAX_TABLES = int(os.getenv("MAX_TABLES", 10))

MIN_COLUMNS = int(os.getenv("MIN_COLUMNS", 3))
MAX_COLUMNS = int(os.getenv("MAX_COLUMNS", 8))

STOP_EVENT = threading.Event()

DATABASES = [
    {
        "dbname": os.getenv("DB_ONE_NAME"),
        "user": os.getenv("DB_ONE_USER"),
        "password": os.getenv("DB_ONE_PASSWORD"),
        "host": os.getenv("DB_ONE_HOST", "localhost"),
        "port": int(os.getenv("DB_ONE_PORT", 5432)),
    },
    {
        "dbname": os.getenv("DB_TWO_NAME"),
        "user": os.getenv("DB_TWO_USER"),
        "password": os.getenv("DB_TWO_PASSWORD"),
        "host": os.getenv("DB_TWO_HOST", "localhost"),
        "port": int(os.getenv("DB_TWO_PORT", 5432)),
    },
]


# logging
logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s | "
        "%(levelname)s | "
        "%(threadName)s | "
        "%(message)s"
    ),
)
logger = logging.getLogger(__name__)


# random data generator

COLUMN_TYPES = {
    "INTEGER": "INTEGER",
    "TEXT": "TEXT",
    "FLOAT": "DOUBLE PRECISION",
    "BOOLEAN": "BOOLEAN",
    "TIMESTAMP": "TIMESTAMPTZ",
}


def random_string(length=12):
    return "".join(
        random.choices(
            string.ascii_letters + string.digits,
            k=length,
        )
    )


def random_value(column_type):

    if column_type == "INTEGER":
        return random.randint(1, 100000)

    if column_type == "TEXT":
        return random_string(random.randint(5, 30))

    if column_type == "FLOAT":
        return round(random.uniform(1, 10000), 2)

    if column_type == "BOOLEAN":
        return random.choice([True, False])

    if column_type == "TIMESTAMP":
        return datetime.now(timezone.utc)

    raise ValueError(f"Unsupported type: {column_type}")


# table creation

def create_random_tables(conn):
    tables = {}
    table_count = random.randint(
        MIN_TABLES,
        MAX_TABLES,
    )
    with conn.cursor() as cursor:
        for _ in range(table_count):
            table_name = (
                "random_table_"
                + random_string(8).lower()
            )
            column_count = random.randint(
                MIN_COLUMNS,
                MAX_COLUMNS,
            )

            columns = {}
            for index in range(column_count):
                column_name = f"column_{index + 1}"
                columns[column_name] = random.choice(
                    list(COLUMN_TYPES.keys())
                )
            definitions = [
                sql.SQL("{} BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY").format(
                    sql.Identifier("id")
                )
            ]

            for column_name, column_type in columns.items():
                definitions.append(
                    sql.SQL("{} {}").format(
                        sql.Identifier(column_name),
                        sql.SQL(COLUMN_TYPES[column_type]),
                    )
                )

            query = sql.SQL(
                "CREATE TABLE {} ({})"
            ).format(
                sql.Identifier(table_name),
                sql.SQL(", ").join(definitions),
            )

            cursor.execute(query)
            tables[table_name] = columns
            logger.info(
                "CREATED TABLE | %s",
                table_name,
            )

    conn.commit()
    return tables


# insert
def insert_record(conn, table_name, columns):
    column_names = list(columns.keys())
    values = [
        random_value(columns[name])
        for name in column_names
    ]
    query = sql.SQL(
        "INSERT INTO {} ({}) VALUES ({}) RETURNING id"
    ).format(
        sql.Identifier(table_name),
        sql.SQL(", ").join(
            sql.Identifier(name)
            for name in column_names
        ),
        sql.SQL(", ").join(
            sql.Placeholder()
            for _ in column_names
        ),
    )
    with conn.cursor() as cursor:
        cursor.execute(query, values)
        record_id = cursor.fetchone()[0]
    conn.commit()
    logger.info(
        "INSERT | table=%s | id=%s",
        table_name,
        record_id,
    )


# select
def select_record(conn, table_name):
    query = sql.SQL(
        "SELECT * FROM {} ORDER BY RANDOM() LIMIT 1"
    ).format(
        sql.Identifier(table_name)
    )
    with conn.cursor() as cursor:
        cursor.execute(query)
        record = cursor.fetchone()

    conn.commit()
    logger.info(
        "SELECT | table=%s | found=%s",
        table_name,
        record is not None,
    )


# update
def update_record(conn, table_name, columns):
    column_name = random.choice(
        list(columns.keys())
    )
    value = random_value(columns[column_name])
    query = sql.SQL(
        """
        UPDATE {}
        SET {} = %s
        WHERE id = (
            SELECT id
            FROM {}
            ORDER BY RANDOM()
            LIMIT 1
        )
        RETURNING id
        """
    ).format(
        sql.Identifier(table_name),
        sql.Identifier(column_name),
        sql.Identifier(table_name),
    )
    with conn.cursor() as cursor:
        cursor.execute(query, (value,))
        result = cursor.fetchone()

    conn.commit()
    logger.info(
        "UPDATE | table=%s | id=%s",
        table_name,
        result[0] if result else None,
    )


# delete
def delete_record(conn, table_name):
    query = sql.SQL(
        """
        DELETE FROM {}
        WHERE id = (
            SELECT id
            FROM {}
            ORDER BY RANDOM()
            LIMIT 1
        )
        RETURNING id
        """
    ).format(
        sql.Identifier(table_name),
        sql.Identifier(table_name),
    )

    with conn.cursor() as cursor:
        cursor.execute(query)
        result = cursor.fetchone()

    conn.commit()
    logger.info(
        "DELETE | table=%s | id=%s",
        table_name,
        result[0] if result else None,
    )


# database worker
def database_worker(config):
    database_name = config["dbname"]
    conn = None
    try:
        logger.info(
            "CONNECTING | database=%s",
            database_name,
        )

        conn = psycopg2.connect(**config)
        conn.autocommit = False
        logger.info(
            "CONNECTED | database=%s",
            database_name,
        )
        tables = create_random_tables(conn)
        operations = [
            ("INSERT", insert_record),
            ("SELECT", select_record),
            ("UPDATE", update_record),
            ("DELETE", delete_record),
        ]
        while not STOP_EVENT.is_set():
            table_name = random.choice(
                list(tables.keys())
            )
            columns = tables[table_name]
            operation_name, operation = random.choice(
                operations
            )
            try:
                if operation_name in ("INSERT", "UPDATE"):
                    operation(
                        conn,
                        table_name,
                        columns,
                    )
                else:
                    operation(
                        conn,
                        table_name,
                    )
            except psycopg2.Error:
                conn.rollback()
                logger.exception(
                    "OPERATION FAILED | database=%s | operation=%s",
                    database_name,
                    operation_name,
                )
            delay = random.uniform(
                MIN_DELAY_MS / 1000,
                MAX_DELAY_MS / 1000,
            )

            # interruptible sleep for immediate shutdown
            STOP_EVENT.wait(delay)
    except Exception:
        logger.exception(
            "DATABASE WORKER FAILED | database=%s",
            database_name,
        )
    finally:
        if conn is not None:
            conn.close()
        logger.info(
            "DISCONNECTED | database=%s",
            database_name,
        )


# shutdown
def shutdown_handler(signum, frame):
    if not STOP_EVENT.is_set():
        logger.info(
            "SHUTDOWN SIGNAL RECEIVED. STOPPING WORKERS..."
        )
        STOP_EVENT.set()


# main
def main():
    signal.signal(
        signal.SIGINT,
        shutdown_handler,
    )
    signal.signal(
        signal.SIGTERM,
        shutdown_handler,
    )
    logger.info("=" * 60)
    logger.info("POSTGRESQL RANDOM CRUD GENERATOR")
    logger.info("=" * 60)

    logger.info(
        "Databases: %s",
        [db["dbname"] for db in DATABASES],
    )
    logger.info(
        "Operation delay: %s-%sms",
        MIN_DELAY_MS,
        MAX_DELAY_MS,
    )
    logger.info(
        "Running continuously. Press CTRL+C to stop."
    )

    with ThreadPoolExecutor(
        max_workers=len(DATABASES),
        thread_name_prefix="postgres-worker",
    ) as executor:
        futures = [
            executor.submit(database_worker, config)
            for config in DATABASES
        ]
        for future in futures:
            try:
                future.result()
            except Exception:
                logger.exception("Worker terminated unexpectedly")

    logger.info("ALL DATABASE WORKERS STOPPED.")


if __name__ == "__main__":
    main()
