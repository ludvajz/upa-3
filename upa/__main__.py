import argparse
import importlib
import sys
from pathlib import Path

from . import sources
from .common import json_text, writer_lock


DATASETS = ("cassandra", "mongo", "neo4j", "influx")


def arguments():
    parser = argparse.ArgumentParser(description="Projekt UPA nad pražskými otevřenými daty")
    subcommands = parser.add_subparsers(dest="action", required=True)
    fetch = subcommands.add_parser("fetch", help="Stáhne katalogové distribuce")
    fetch.add_argument("--refresh", action="store_true", help="Stáhne současné verze všech souborů")
    for operation in ("import", "query"):
        subcommand = subcommands.add_parser(operation, help={
            "import": "Vytvoří úložiště a zapíše zdrojová data",
            "query": "Spustí ukázkový databázový dotaz",
        }[operation])
        subcommand.add_argument("dataset", choices=(*DATASETS, "all"))
        if operation == "import":
            subcommand.add_argument(
                "--input", action="append", type=Path, default=[],
                help="Lokální soubor. U InfluxDB lze volbu opakovat v pořadí vydání",
            )
    return parser.parse_args()


def run(args):
    if args.action == "fetch":
        with writer_lock():
            return sources.fetch(refresh=args.refresh)
    datasets = DATASETS if args.dataset == "all" else (args.dataset,)
    modules = {name: importlib.import_module(f".{name}_import", "upa") for name in datasets}
    if args.action == "query":
        return {name: module.example_query() for name, module in modules.items()}

    if args.input and args.dataset == "all":
        raise ValueError("--input se používá pro jednu konkrétní databázi")
    with writer_lock():
        return {name: module.import_sources(sources.inputs(name, args.input)) for name, module in modules.items()}


def main():
    try:
        print(json_text(run(arguments())), end="")
    except Exception as error:
        print(f"Chyba ({type(error).__name__}) {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
