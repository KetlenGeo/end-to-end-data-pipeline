"""Mede a carga inicial e incremental completas, incluindo escrita e auditoria."""
import argparse
import json
import platform
from pathlib import Path
from statistics import median
import tempfile
from time import perf_counter
from pipeline import run,session,current_snapshot


def measure(spark,size,repeats):
    samples={"initial":[],"incremental":[]}
    for i in range(repeats+1):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            for version,name in ((1,"initial"),(2,"incremental")):
                start=perf_counter()
                report=run(spark,root,size,version)
                elapsed=perf_counter()-start
                expected=(size if version==1 else size//2,size,size//50 if version==1 else size//100)
                if (report["received"],report["total"],report["invalid"])!=expected:
                    raise RuntimeError("Resultado divergente.")
                gold=spark.read.parquet(str(current_snapshot(root)/"gold")).collect()
                if sum(r.entities for r in gold)!=size-expected[2]:
                    raise RuntimeError("Gold divergente.")
                if i:
                    samples[name].append(elapsed)
    return {"entities":size,"samples_seconds":samples,"median_seconds":{k:median(v) for k,v in samples.items()}}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes",nargs="+",type=int,default=[10000,100000])
    parser.add_argument("--repeats",type=int,default=3)
    args=parser.parse_args()
    spark=session()
    try:
        spark.sparkContext.setLogLevel("ERROR")
        print(json.dumps({"scenario":"end_to_end","spark":spark.version,"python":platform.python_version(),"master":spark.sparkContext.master}),flush=True)
        for size in args.sizes:
            print(json.dumps(measure(spark,size,args.repeats)),flush=True)
    finally:
        spark.stop()


if __name__=="__main__":
    main()
