import csv
import json
import os
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
from io import TextIOWrapper
from zipfile import ZipFile

from neo4j import GraphDatabase, RoutingControl

from .common import chunks, command


START = "U321S1"
END = "U539S1"
MERGE_STOPS = """
UNWIND $rows AS row
MERGE (s:Stop {id: row.id})
SET s += row
"""
MERGE_EDGES = """
UNWIND $rows AS row
MATCH (a:Stop {id: row.start}), (b:Stop {id: row.end})
MERGE (a)-[r:NEXT {id: row.id}]->(b)
SET r.route_id = row.route_id, r.line = row.line, r.route_type = row.route_type,
    r.direction = row.direction, r.snapshot = $snapshot
"""
PUBLISH = """
MERGE (f:PidFeed {id: 'pid'})
SET f.sha256 = $snapshot, f.feed_start = $feed_start, f.feed_end = $feed_end
"""


@dataclass(frozen=True)
class Topology:
    stops: list
    edges: list
    feed_start: str
    feed_end: str
    statistics: dict


@contextmanager
def csv_rows(archive, name):
    with TextIOWrapper(archive.open(name), encoding="utf-8-sig", newline="") as stream:
        yield csv.DictReader(stream)


def index_records(archive, name, key):
    indexed = {}
    with csv_rows(archive, name) as rows:
        for row in rows:
            identifier = row[key]
            if not identifier or identifier in indexed:
                raise ValueError(f"{name} má chybějící nebo duplicitní klíč {identifier!r}")
            indexed[identifier] = row
    if not indexed:
        raise ValueError(f"{name} je prázdný")
    return indexed


def parse_gtfs(source):
    with ZipFile(source.path) as archive:
        routes = index_records(archive, "routes.txt", "route_id")
        trips = index_records(archive, "trips.txt", "trip_id")
        stops = index_records(archive, "stops.txt", "stop_id")
        with csv_rows(archive, "feed_info.txt") as rows:
            feed = next(rows)
        canonical = {}
        for stop_id, row in stops.items():
            parent_id = row["parent_station"]
            if parent_id and row["location_type"] in ("0", ""):
                if stops[parent_id]["location_type"] != "1":
                    raise ValueError(f"Zastávka {stop_id} má neplatnou nadřazenou stanici")
                canonical[stop_id] = parent_id
            else:
                canonical[stop_id] = stop_id

        calls_by_trip = defaultdict(list)
        calls_total = skipped = 0
        with csv_rows(archive, "stop_times.txt") as rows:
            for row in rows:
                calls_total += 1
                trip_id, stop_id = row["trip_id"], row["stop_id"]
                if trip_id not in trips:
                    raise ValueError(f"stop_times odkazuje na neznámý spoj {trip_id}")
                stop = stops[stop_id]
                if (stop["location_type"] not in ("0", "") or stop_id.startswith("T")
                        or row["pickup_type"] == row["drop_off_type"] == "1"):
                    skipped += 1
                    continue
                calls_by_trip[trip_id].append((int(row["stop_sequence"]), canonical[stop_id]))

    nodes = set()
    segments = set()
    for trip_id, calls in calls_by_trip.items():
        trip = trips[trip_id]
        route_id = trip["route_id"]
        if route_id not in routes:
            raise ValueError(f"Spoj {trip_id} odkazuje na neznámou linku {route_id}")
        calls.sort()
        previous_sequence = -1
        previous_stop = None
        for sequence, stop in calls:
            if sequence <= previous_sequence:
                raise ValueError(f"Spoj {trip_id} má nejednoznačné pořadí zastávek")
            nodes.add(stop)
            if previous_stop is not None and stop != previous_stop:
                segments.add((route_id, trip.get("direction_id", ""), previous_stop, stop))
            previous_sequence = sequence
            previous_stop = stop
    if not nodes or not segments:
        raise ValueError("GTFS nevytváří neprázdnou síť zastávek a úseků")
    vertices = [
        {
            "id": identifier,
            "name": stops[identifier]["stop_name"],
            "lat": float(stops[identifier]["stop_lat"]),
            "lon": float(stops[identifier]["stop_lon"]),
            "zone": stops[identifier]["zone_id"],
            "asw_node_id": stops[identifier].get("asw_node_id", ""),
            "asw_stop_id": stops[identifier].get("asw_stop_id", ""),
        }
        for identifier in sorted(nodes)
    ]
    edges = [
        {
            "id": json.dumps(key, separators=(",", ":"), ensure_ascii=False),
            "route_id": key[0],
            "line": routes[key[0]]["route_short_name"],
            "route_type": int(routes[key[0]]["route_type"]),
            "direction": key[1],
            "start": key[2],
            "end": key[3],
        }
        for key in sorted(segments)
    ]
    statistics = {
        "routes_in_source": len(routes),
        "trips_in_source": len(trips),
        "stops_in_source": len(stops),
        "stop_times_in_source": calls_total,
        "nonpassenger_calls": skipped,
    }
    return Topology(vertices, edges, feed["feed_start_date"], feed["feed_end_date"], statistics)


@contextmanager
def connect():
    with GraphDatabase.driver(os.getenv("UPA_NEO4J_URL", "bolt://neo4j:7687")) as driver:
        yield driver


def initialize(driver):
    for statement in command("neo4j-schema.cypher").split(";"):
        if statement.strip():
            driver.execute_query(statement, database_="neo4j")


def write_graph(driver, topology, snapshot):
    def publish(transaction):
        for batch in chunks(topology.stops, 1000):
            transaction.run(MERGE_STOPS, rows=batch).consume()
        for batch in chunks(topology.edges, 1000):
            transaction.run(MERGE_EDGES, rows=batch, snapshot=snapshot).consume()
        transaction.run(
            PUBLISH, snapshot=snapshot, feed_start=topology.feed_start, feed_end=topology.feed_end
        ).consume()

    with driver.session(database="neo4j") as session:
        session.execute_write(publish)
    return topology.statistics | {
        "nodes_written": len(topology.stops),
        "edges_written": len(topology.edges),
        "feed_start": topology.feed_start,
        "feed_end": topology.feed_end,
    }


def import_sources(sources):
    source = sources[0]
    topology = parse_gtfs(source)
    with connect() as driver:
        initialize(driver)
        return write_graph(driver, topology, source.sha256)


def query(driver):
    result = driver.execute_query(
        command("neo4j-query.cypher"),
        start=START,
        end=END,
        database_="neo4j",
        routing_=RoutingControl.READ,
    )
    return [record.data() for record in result.records]


def example_query():
    with connect() as driver:
        return query(driver)
