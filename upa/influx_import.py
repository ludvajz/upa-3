import csv
import json
import os
import re
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, time, timezone
from decimal import Decimal
from io import StringIO
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from .common import chunks, command


ORG = "upa"
BUCKET = "upa_rain"
MEASUREMENT = "daily_rain"
PRAGUE = ZoneInfo("Europe/Prague")
STATION_HEADER = re.compile(r"(D\d{2})\s*[-–]")
AMOUNT = re.compile(r"[+-]?\d+(?:[.,]\d+)?")
METADATA_LABELS = {"Adresa", "X", "Y", "Z", "Datum"}


@dataclass(frozen=True)
class RainExport:
    points: dict
    statistics: dict


def parse_rain(source):
    raw = source.path.read_bytes()
    encoding = "utf-8-sig"
    try:
        content = raw.decode(encoding)
    except UnicodeDecodeError:
        encoding = "cp1250"
        content = raw.decode(encoding)

    rows = csv.reader(StringIO(content, newline=""), delimiter=";", strict=True)
    header = next(rows)
    if len(header) < 2 or header[0] != "Název srážkoměrné stanice":
        raise ValueError(f"Neočekávaná hlavička v {source.path.name}")
    columns = [STATION_HEADER.match(column.strip()) for column in header[1:]]
    if any(column is None for column in columns):
        raise ValueError(f"Chybný sloupec stanice v {source.path.name}")
    stations = [column.group(1) for column in columns]
    if len(set(stations)) != len(stations):
        raise ValueError(f"Duplicitní stanice v {source.path.name}")
    points = {}
    days = set()
    invalid = Counter()
    for row in rows:
        if not row or not any(cell.strip() for cell in row):
            continue
        if len(row) != len(header):
            raise ValueError(f"Chybná šířka řádku {rows.line_num} v {source.path.name}")
        label = row[0].strip()
        if label in METADATA_LABELS:
            continue
        day = datetime.strptime(label, "%d.%m.%Y %H:%M")
        if day.time() != time.min or day.date() in days:
            raise ValueError(f"Nejednoznačný den {label} v {source.path.name}")
        days.add(day.date())
        for station, cell in zip(stations, row[1:], strict=True):
            value = cell.strip()
            if not value:
                invalid["empty"] += 1
            elif not AMOUNT.fullmatch(value):
                invalid["non_numeric"] += 1
            else:
                amount = Decimal(value.replace(",", "."))
                if amount < 0:
                    invalid["negative"] += 1
                else:
                    points[(station, day.date())] = amount
    if not points:
        raise ValueError(f"Distribuce {source.path.name} nemá platná měření")
    return RainExport(
        points,
        {
            "name": source.path.name,
            "encoding": encoding,
            "stations": len(stations),
            "first_day": min(days).isoformat(),
            "last_day": max(days).isoformat(),
            "days": len(days),
            "valid": len(points),
            "invalid": dict(invalid),
        },
    )


def utc_midnight(day):
    return datetime.combine(day, time.min, tzinfo=PRAGUE).astimezone(timezone.utc)


def api(
    path, method="GET", body=None, query=None, accept="application/json",
    content_type="application/json", *, missing_ok=False,
):
    base = os.getenv("UPA_INFLUX_URL", "http://influx:8086").rstrip("/")
    token = os.environ.get("UPA_INFLUX_TOKEN", "upa-local-demo-token")
    url = base + path
    if query:
        url += "?" + urlencode(query)
    payload = json.dumps(body).encode("utf-8") if isinstance(body, dict) else body
    request = Request(
        url,
        method=method,
        data=payload,
        headers={"Authorization": f"Token {token}", "Content-Type": content_type, "Accept": accept},
    )
    try:
        with urlopen(request, timeout=60) as response:
            return response.read()
    except HTTPError as error:
        if missing_ok and error.code == 404:
            error.close()
            return None
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"InfluxDB {method} {path} vrátil HTTP {error.code} ({detail})") from error
    except URLError as error:
        raise RuntimeError(f"InfluxDB {method} {path} selhal ({error.reason})") from error


def initialize():
    organizations = json.loads(api("/api/v2/orgs", query={"org": ORG}))["orgs"]
    org_id = organizations[0]["id"]
    response = api("/api/v2/buckets", query={"orgID": org_id, "name": BUCKET}, missing_ok=True)
    buckets = json.loads(response)["buckets"] if response is not None else []
    if buckets:
        if any(rule["everySeconds"] for rule in buckets[0]["retentionRules"]):
            raise ValueError(f"Bucket {BUCKET} musí mít neomezenou retenci")
    else:
        definition = json.loads(command("influx-bucket.json"))
        api("/api/v2/buckets", method="POST", body=definition | {"orgID": org_id})


def write_points(points):
    lines = []
    for (station, day), amount in points.items():
        timestamp = int(utc_midnight(day).timestamp())
        lines.append(f"{MEASUREMENT},station_id={station} amount_mm={amount:f} {timestamp}")
    for batch in chunks(lines, 2000):
        api(
            "/api/v2/write",
            method="POST",
            body=("\n".join(batch) + "\n").encode("ascii"),
            query={"org": ORG, "bucket": BUCKET, "precision": "s"},
            content_type="text/plain; charset=utf-8",
        )


def import_sources(sources):
    exports = [parse_rain(source) for source in sources]
    initialize()
    for export in exports:
        write_points(export.points)
    points = set().union(*(export.points for export in exports))
    return {"unique_keys_in_inputs": len(points), "files": [export.statistics for export in exports]}


def query_csv(flux):
    content = api(
        "/api/v2/query",
        method="POST",
        body={"query": flux, "type": "flux", "dialect": {"header": True, "annotations": ["default"]}},
        query={"org": ORG},
        accept="text/csv",
    )
    result = []
    header, defaults = [], []
    for row in csv.reader(StringIO(content.decode("utf-8"))):
        if not row:
            continue
        if row[0] == "#default":
            defaults = row
        elif row[0].startswith("#"):
            continue
        elif row[1:3] == ["result", "table"]:
            header = row
        elif row[1:3] == ["error", "reference"]:
            raise RuntimeError(f"Flux ukončil odpověď chybou ({content.decode('utf-8')})")
        else:
            if not header or len(row) != len(header):
                raise ValueError("Neočekávaný výstup Flux CSV")
            result.append({
                key: value or (defaults[index] if index < len(defaults) else "")
                for index, (key, value) in enumerate(zip(header, row, strict=True))
                if key and key != "table"
            })
    return result


def example_query():
    sums = {}
    observed_days = {}
    for row in query_csv(command("influx-query.flux")):
        month = datetime.fromisoformat(row["_time"]).astimezone(PRAGUE).strftime("%Y-%m")
        if row["result"] == "monthly_mm":
            sums[month] = float(row["_value"])
        elif row["result"] == "days":
            observed_days[month] = int(row["_value"])
    if sums.keys() != observed_days.keys():
        raise ValueError("Flux vrátil rozdílná okna úhrnů a počtů měření")
    return [{"month": month, "amount_mm": sums[month], "days": observed_days[month]} for month in sorted(sums)]
