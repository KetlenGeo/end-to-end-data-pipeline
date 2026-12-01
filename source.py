"""Adapta dimensões do gerador de frotas a um log de eventos sintético."""
import json
import sqlite3
from components import generate

SCHEMA = """
CREATE TABLE IF NOT EXISTS source_rows(version INTEGER NOT NULL,id INTEGER NOT NULL,value TEXT NOT NULL,PRIMARY KEY(version,id));
CREATE TABLE IF NOT EXISTS bronze(version INTEGER NOT NULL,id INTEGER NOT NULL,value TEXT NOT NULL,PRIMARY KEY(version,id));
CREATE TABLE IF NOT EXISTS customers(customer_id INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS source_config(id INTEGER PRIMARY KEY CHECK(id=1),entities INTEGER NOT NULL,seed INTEGER NOT NULL);
"""


def seed_source(db: sqlite3.Connection, entities: int, version: int, seed: int = 42) -> None:
    if entities < 100 or entities % 100 or version not in (1,2):
        raise ValueError("Entidades múltiplas de 100 e versão 1 ou 2.")
    db.executescript(SCHEMA)
    with db:
        db.execute("INSERT OR IGNORE INTO source_config VALUES(1,?,?)",(entities,seed))
        if db.execute("SELECT entities,seed FROM source_config").fetchone() != (entities,seed):
            raise ValueError("Configuração da origem não pode mudar.")
        if db.execute("SELECT 1 FROM source_rows WHERE version=? LIMIT 1",(version,)).fetchone():
            return
        if version == 2 and not db.execute("SELECT 1 FROM source_rows WHERE version=1 LIMIT 1").fetchone():
            raise ValueError("A carga inicial é obrigatória.")
        if version == 1:
            customers = generate(seed)["dCliente"]["IdCliente"].tolist()
            db.executemany("INSERT INTO customers VALUES(?)",((int(i),) for i in customers))
        customers = [row[0] for row in db.execute("SELECT customer_id FROM customers ORDER BY customer_id")]
        def records():
            # Versão 2 corrige os defeitos e atualiza metade das entidades.
            for i in range(entities if version == 1 else entities//2):
                customer = customers[i % len(customers)]
                value = {"entity_id":i,"customer_id":-1 if version==1 and i%100==0 else customer,
                         "amount_cents":-100 if version==1 and i%100==1 else 1000+i%900,
                         "status":"OPEN" if version==1 else "PAID"}
                yield version,i,json.dumps(value,separators=(",",":"))
        db.executemany("INSERT INTO source_rows VALUES(?,?,?)",records())


def consume(db: sqlite3.Connection, rows: list[tuple]) -> None:
    db.executemany("INSERT INTO bronze VALUES(?,?,?) ON CONFLICT(version,id) DO NOTHING",rows)
