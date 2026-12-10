import json
import math
import os
from contextlib import contextmanager

from pymongo import MongoClient, ReplaceOne

from .common import chunks, command
from .sources import read_json


def parse_stops(source):
    export = read_json(source.path)
    groups = export["stopGroups"]
    if str(export["dataFormatVersion"]) != "3" or not isinstance(groups, list) or not groups:
        raise ValueError("Očekává se JSON zastávek PID ve verzi 3 s neprázdným polem stopGroups")
    documents = {}
    for group in groups:
        common = {key: value for key, value in group.items() if key != "stops"}
        for stop in group["stops"]:
            identifier = stop["id"]
            if not isinstance(identifier, str) or not identifier or identifier in documents:
                raise ValueError(f"Chybějící nebo duplicitní identifikátor sloupku {identifier!r}")
            lon, lat = stop["lon"], stop["lat"]
            if (
                type(lon) not in (int, float)
                or type(lat) not in (int, float)
                or not math.isfinite(lon) or not math.isfinite(lat)
                or not (-180 <= lon <= 180 and -90 <= lat <= 90)
            ):
                raise ValueError(f"Neplatná poloha sloupku {identifier}")
            if not isinstance(stop["lines"], list) or not isinstance(stop["gtfsIds"], list):
                raise ValueError(f"Chybné či chybějící pole linek nebo GTFS ID u sloupku {identifier}")
            documents[identifier] = stop | {
                "_id": identifier,
                "group": common,
                "position": {"type": "Point", "coordinates": [lon, lat]},
            }
    if not documents:
        raise ValueError("Export neobsahuje žádné sloupky")
    return list(documents.values()), len(groups), export["generatedAt"]


@contextmanager
def connect():
    with MongoClient(os.getenv("UPA_MONGO_URL", "mongodb://mongo:27017"), serverSelectionTimeoutMS=10000) as client:
        yield client.upa


def initialize(database):
    database.command(json.loads(command("mongo-schema.json")))


def write_stops(database, documents, generation):
    if not documents:
        raise ValueError("Zápis sloupků vyžaduje neprázdný vstup")
    for batch in chunks(documents, 500):
        database.stops.bulk_write(
            [
                ReplaceOne(
                    {"_id": document["_id"]},
                    document | {"generation": generation, "active": True},
                    upsert=True,
                )
                for document in batch
            ],
            ordered=False,
        )
    retired = database.stops.update_many(
        {"active": True, "generation": {"$ne": generation}},
        {"$set": {"active": False}},
    )
    return {"stops_written": len(documents), "stops_deactivated": retired.modified_count}


def import_sources(sources):
    source = sources[0]
    documents, group_count, generated_at = parse_stops(source)
    with connect() as database:
        initialize(database)
        summary = write_stops(database, documents, source.sha256)
    return summary | {"groups_in_source": group_count, "generated_at": generated_at}


def pipeline():
    return json.loads(command("mongo-query.json"))


def query(database):
    return list(database.stops.aggregate(pipeline()))


def example_query():
    with connect() as database:
        return query(database)
