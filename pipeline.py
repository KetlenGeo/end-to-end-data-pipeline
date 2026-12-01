"""Integra ingestão, transformação, qualidade e observabilidade em execução local."""
import argparse
from contextlib import closing
import json
import logging
import os
from pathlib import Path
import sqlite3
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F, types as T
from components import (scan, latest, Rule, evaluate, summarize, split, require_pass,
                        mark_reference, validate_schema, Monitor, QualityError)
from source import seed_source, consume

SCHEMA = T.StructType([T.StructField("entity_id",T.LongType()),T.StructField("customer_id",T.LongType()),
                       T.StructField("amount_cents",T.LongType()),T.StructField("status",T.StringType())])


def export_bronze(db, path):
    # Exportação em fluxo, sem coletar a origem inteira na memória Python.
    with path.open("w",encoding="utf-8") as out:
        for version, value in db.execute("SELECT version,value FROM bronze ORDER BY version,id"):
            out.write(json.dumps({"version":version,**json.loads(value)},separators=(",",":"))+"\n")


def current_snapshot(root: Path) -> Path:
    snapshot = (root / "CURRENT").read_text().strip()
    return root / "snapshots" / snapshot


def run(spark, root: Path, entities: int, version: int, *, tolerance: float = 0.02, replay=None):
    root.mkdir(parents=True,exist_ok=True)
    snapshot = root / "snapshots" / uuid4().hex
    snapshot.mkdir(parents=True)
    monitor = Monitor(str(root/"audit.sqlite3"))
    with monitor.track("fleet","pipeline",600) as (parent,_):
        with monitor.track("fleet","source",300,parent) as (_,metrics):
            with closing(sqlite3.connect(root/"source.sqlite3")) as db:
                seed_source(db,entities,version)
        with monitor.track("fleet","bronze",300,parent) as (_,metrics):
            with closing(sqlite3.connect(root/"source.sqlite3")) as db:
                received = scan(db,consume,batch_size=10000,replay=replay)
                metrics.add(received,received,0)
                export_bronze(db,snapshot/"bronze.jsonl")
                customers = spark.createDataFrame(db.execute("SELECT customer_id FROM customers").fetchall(),"customer_id long")
        with monitor.track("fleet","silver",300,parent) as (_,metrics):
            raw = spark.read.schema(T.StructType([T.StructField("version",T.LongType()),*SCHEMA.fields])).json(str(snapshot/"bronze.jsonl"))
            validate_schema(raw,{f.name:f.dataType for f in SCHEMA.fields})
            current = latest(raw,["entity_id"],["version"])
            marked = evaluate(mark_reference(current,customers,"customer_id"),rules(tolerance)).cache()
            try:
                checks = rules(tolerance)
                report = summarize(marked,checks)
                metrics.add(report.total,report.total-report.invalid,report.invalid)
                valid, quarantine = split(marked)
                quarantine.write.mode("errorifexists").parquet(str(snapshot/"quarantine"))
                try:
                    require_pass(report)
                except ValueError as error:
                    raise QualityError("Limite de qualidade excedido.") from error
                valid.drop("_reference_exists").write.mode("errorifexists").parquet(str(snapshot/"silver"))
            finally:
                marked.unpersist()
        with monitor.track("fleet","gold",300,parent) as (_,metrics):
            silver = spark.read.parquet(str(snapshot/"silver"))
            gold = silver.groupBy("status").agg(F.count("*").alias("entities"),F.sum("amount_cents").alias("amount_cents"))
            gold.write.mode("errorifexists").parquet(str(snapshot/"gold"))
            metrics.add(report.total-report.invalid,report.total-report.invalid,0)
        # Publicação por ponteiro atômico local; snapshots anteriores permanecem disponíveis.
        pointer = root / (".current-"+snapshot.name)
        pointer.write_text(snapshot.name+"\n")
        os.replace(pointer,root/"CURRENT")
    return {"received":received,"total":report.total,"invalid":report.invalid,"snapshot":snapshot.name}


def rules(tolerance):
    return [Rule("customer_reference",F.col("_reference_exists"),tolerance),
            Rule("positive_amount",F.col("amount_cents")>0,tolerance),
            Rule("valid_status",F.col("status").isin("OPEN","PAID"))]


def session():
    return (SparkSession.builder.master("local[2]").appName("end-to-end")
            .config("spark.sql.shuffle.partitions","4").config("spark.ui.enabled","false").getOrCreate())


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root",type=Path,default=Path("output"))
    parser.add_argument("--entities",type=int,default=10000)
    parser.add_argument("--version",type=int,choices=[1,2],default=1)
    args=parser.parse_args()
    logging.basicConfig(level=logging.INFO,format="%(message)s")
    spark=session()
    try:
        print(json.dumps(run(spark,args.root,args.entities,args.version)))
    finally:
        spark.stop()


if __name__=="__main__":
    main()
