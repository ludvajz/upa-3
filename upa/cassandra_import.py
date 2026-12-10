import os
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent, execute_concurrent_with_args
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import BatchStatement, BatchType

from .common import chunks, command
from .sources import read_json


EXPORT_YEAR = 2026
SAMPLE_SUPPLIER = "02795281"
SAMPLE_MONTH = 10
TEXT_FIELDS = (
    "ac_ag", "ktg_naz_upr", "nazev_esu", "ico_esu", "ac_esu", "zkr_typ", "vs",
    "mena_zkr", "popis", "pol", "nazev_kry", "ac_sml",
)
AMOUNT_FIELDS = ("c_mena", "c_dok", "c_kry")
DATE_FIELDS = ("dat_uup", "dat_vyst", "dat_spl", "dat_uhr")
BASE_COLUMNS = ("export_year", *TEXT_FIELDS, *AMOUNT_FIELDS, *DATE_FIELDS)
VIEW_COLUMNS = (
    "export_year", "ico_esu", "pay_month", "dat_uhr", "ac_ag", "nazev_esu", "c_dok", "zkr_typ",
)
FIND_KEY = "SELECT ico_esu, dat_uhr FROM upa.invoice_by_id WHERE export_year = ? AND ac_ag = ?"
DELETE_VIEW = """
DELETE FROM upa.invoices_by_supplier_month
WHERE export_year = ? AND ico_esu = ? AND pay_month = ? AND dat_uhr = ? AND ac_ag = ?
"""


def parse_invoices(source):
    rows = read_json(source.path)["data"]["row"]
    if not isinstance(rows, list) or not rows:
        raise ValueError("JSON faktur musí obsahovat neprázdné pole data.row")
    seen = set()
    invoices = []
    for row in rows:
        values = {name: row.get(name, "") if name in {"popis", "nazev_kry", "ac_sml"} else row[name]
                  for name in TEXT_FIELDS}
        if not all(isinstance(value, str) for value in values.values()):
            raise ValueError("Textové údaje faktury mají chybný typ")
        for key in ("ac_ag", "ico_esu"):
            values[key] = values[key].strip()
        identifier = values["ac_ag"]
        if not identifier or identifier in seen:
            raise ValueError(f"Chybějící nebo duplicitní agendové číslo {identifier!r}")
        values.update({name: Decimal(row[name]) for name in AMOUNT_FIELDS})
        if any(not values[name].is_finite() for name in AMOUNT_FIELDS):
            raise ValueError(f"Neplatná částka u dokladu {identifier}")
        for name in DATE_FIELDS:
            raw = row[name].strip()
            values[name] = datetime.strptime(raw, "%d.%m.%Y").date() if raw else None
        if not values["dat_uhr"] or values["dat_uhr"].year != EXPORT_YEAR:
            raise ValueError(f"Doklad {identifier} má datum úhrady mimo rok {EXPORT_YEAR}")
        values["export_year"] = EXPORT_YEAR
        values["pay_month"] = values["dat_uhr"].month
        seen.add(identifier)
        invoices.append(values)
    return invoices


def insert_cql(table, columns):
    names = ", ".join(columns)
    binds = ", ".join("?" for _ in columns)
    return f"INSERT INTO upa.{table} ({names}) VALUES ({binds})"


def month_bounds(year, month):
    start = date(year, month, 1)
    stop = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    return start, stop


@contextmanager
def connect():
    policy = TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="dc1"))
    with Cluster(
        [os.getenv("UPA_CASSANDRA_HOST", "cassandra")],
        protocol_version=4,
        load_balancing_policy=policy,
        connect_timeout=15,
    ) as cluster:
        session = cluster.connect()
        session.default_timeout = 60
        yield session


def initialize(session):
    for statement in command("cassandra-schema.cql").split(";"):
        if statement.strip():
            session.execute(statement)


def prepared(session, cql):
    statement = session.prepare(cql)
    statement.consistency_level = ConsistencyLevel.LOCAL_QUORUM
    statement.is_idempotent = True
    return statement


def write_invoices(session, invoices):
    find_key = prepared(session, FIND_KEY)
    base_insert = prepared(session, insert_cql("invoice_by_id", BASE_COLUMNS))
    view_insert = prepared(session, insert_cql("invoices_by_supplier_month", VIEW_COLUMNS))
    view_delete = prepared(session, DELETE_VIEW)
    moved = 0
    for batch in chunks(invoices, 256):
        stored_keys = execute_concurrent_with_args(
            session, find_key, [(item["export_year"], item["ac_ag"]) for item in batch],
            concurrency=32,
        )
        writes = []
        for item, (_, result) in zip(batch, stored_keys, strict=True):
            old = result.one()
            mutation = BatchStatement(
                batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.LOCAL_QUORUM
            )
            mutation.is_idempotent = True
            if old and old.ico_esu:
                old_date = old.dat_uhr.date()
                if (old.ico_esu, old_date) != (item["ico_esu"], item["dat_uhr"]):
                    mutation.add(view_delete, (
                        item["export_year"], old.ico_esu, old_date.month, old_date, item["ac_ag"],
                    ))
                    moved += 1
            mutation.add(base_insert, tuple(item[name] for name in BASE_COLUMNS))
            if item["ico_esu"]:
                mutation.add(view_insert, tuple(item[name] for name in VIEW_COLUMNS))
            writes.append((mutation, None))
        execute_concurrent(session, writes, concurrency=24)
    return {
        "invoices_written": len(invoices),
        "without_supplier_id": sum(not row["ico_esu"] for row in invoices),
        "projection_keys_moved": moved,
    }


def import_sources(sources):
    invoices = parse_invoices(sources[0])
    with connect() as session:
        initialize(session)
        return write_invoices(session, invoices)


def query(session, supplier=SAMPLE_SUPPLIER, month=SAMPLE_MONTH):
    statement = prepared(session, command("cassandra-query.cql"))
    dates = month_bounds(EXPORT_YEAR, month)
    result = session.execute(statement, (EXPORT_YEAR, supplier, month, *dates))
    return [
        row._asdict() | {"dat_uhr": row.dat_uhr.date().isoformat()}
        for row in result
    ]


def example_query():
    with connect() as session:
        return query(session)
