"""Resolve os módulos dos projetos independentes em versões verificadas."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent
for name in ("synthetic-data-generator","data-ingestion-framework","pyspark-transformation-framework",
             "data-quality-framework","data-pipeline-observability"):
    path = ROOT / ".deps" / name
    if not path.is_dir():
        raise RuntimeError("Execute python bootstrap.py antes de utilizar o pipeline.")
    sys.path.append(str(path))

from main import generate
from watermark import scan
from transformations import latest
from quality import Rule, evaluate, summarize, split, require_pass, mark_reference, validate_schema
from observability import Monitor, QualityError
