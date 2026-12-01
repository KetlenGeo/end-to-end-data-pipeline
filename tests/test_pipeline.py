import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from components import QualityError
from pipeline import run, session, current_snapshot


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=session()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_incremental_replay_and_quality_gate(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            first=run(self.spark,root,100,1)
            self.assertEqual((first["received"],first["total"],first["invalid"]),(100,100,2))
            published=current_snapshot(root)
            with self.assertRaises(QualityError):
                run(self.spark,root,100,1,tolerance=0)
            self.assertEqual(current_snapshot(root),published)
            second=run(self.spark,root,100,2)
            self.assertEqual((second["received"],second["total"],second["invalid"]),(50,100,0))
            replay=run(self.spark,root,100,2,replay=(1,1))
            self.assertEqual((replay["received"],replay["total"],replay["invalid"]),(100,100,0))
            repeat=run(self.spark,root,100,2)
            self.assertEqual(repeat["received"],0)
            gold={r.status:(r.entities,r.amount_cents) for r in self.spark.read.parquet(str(current_snapshot(root)/"gold")).collect()}
            self.assertEqual(gold,{"PAID":(50,sum(1000+i for i in range(50))),"OPEN":(50,sum(1000+i for i in range(50,100)))})
            with closing(sqlite3.connect(root/"source.sqlite3")) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM bronze").fetchone()[0],150)
                self.assertEqual(db.execute("SELECT version,id FROM watermarks").fetchone(),(2,49))
            with closing(sqlite3.connect(root/"audit.sqlite3")) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM runs WHERE stage='silver' AND error_category='quality'").fetchone()[0],1)
