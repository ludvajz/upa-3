# Projekt UPA

Návrh úložišť a výsledky dotazů jsou v [PDF](upa-projekt.pdf). Databázové příkazy jsou v adresáři `commands`, katalogové odkazy a distribuce v `sources.json`.

## Spuštění

V adresáři projektu použijte Docker s linuxovými kontejnery a Docker Compose v2.

```powershell
docker compose build upa
docker compose up -d --wait --wait-timeout 600 cassandra mongo neo4j influx
docker compose run --rm upa fetch
docker compose run --rm upa import all
docker compose run --rm upa query all
```

## Aktualizace dat

Novější vydání stáhněte pomocí `docker compose run --rm upa fetch --refresh` a znovu spusťte import. Místo `all` lze zadat `cassandra`, `mongo`, `neo4j` nebo `influx`.

Pro vlastní soubor stejné distribuce použijte `docker compose run --rm upa import <databáze> --input <soubor>`. Cestu zadejte vzhledem k adresáři projektu. U zastávek a jízdních řádů předejte úplný export, u srážek lze vstupy zadat opakovaným `--input` od nejstaršího po nejnovější.
