import os
import sys
import unittest
from datetime import date
from decimal import Decimal
import importlib.util

from pyspark.sql import SparkSession, functions as F, types as T

module_path = os.path.join(os.path.dirname(__file__), "..", "is", "toplu_is.py")
spec = importlib.util.spec_from_file_location("toplu_is_module", module_path)
toplu_is = importlib.util.module_from_spec(spec)
spec.loader.exec_module(toplu_is)
build_dimension_sales_gold = toplu_is.build_dimension_sales_gold
build_stock_movements = toplu_is.build_stock_movements
join_sales_dimensions = toplu_is.join_sales_dimensions
validate_dimension = toplu_is.validate_dimension
validate_starting_stock = toplu_is.validate_starting_stock

os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")


class DimensionAndMovementTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("bsm461-dimension-fixtures")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.warehouse.dir", "file:///tmp/bsm461-fixture-warehouse")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.fact_schema = T.StructType([
            T.StructField("tarih", T.DateType(), True),
            T.StructField("magaza_id", T.IntegerType(), True),
            T.StructField("urun_id", T.IntegerType(), True),
            T.StructField("tur", T.StringType(), True),
            T.StructField("adet", T.IntegerType(), True),
            T.StructField("birim_fiyat", T.DoubleType(), True),
        ])
        cls.product_schema = T.StructType([
            T.StructField("urun_id", T.IntegerType(), True),
            T.StructField("kategori", T.StringType(), True),
            T.StructField("marka", T.StringType(), True),
            T.StructField("birim_maliyet", T.DecimalType(12, 2), True),
        ])
        cls.store_schema = T.StructType([
            T.StructField("magaza_id", T.IntegerType(), True),
            T.StructField("sehir", T.StringType(), True),
            T.StructField("metrekare", T.IntegerType(), True),
        ])

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def fact(self, rows):
        return self.spark.createDataFrame(rows, self.fact_schema)

    def dims(self, products=None, stores=None):
        products = products if products is not None else [
            (1, "gıda", "m1", Decimal("2.50")),
            (2, "ev", "m2", Decimal("3.25")),
        ]
        stores = stores if stores is not None else [(10, "Ankara", 500), (20, "İzmir", 650)]
        p = self.spark.createDataFrame(products, self.product_schema)
        s = self.spark.createDataFrame(stores, self.store_schema)
        return p, s

    def test_all_dimension_rows_match(self):
        p, s = self.dims()
        joined, m = join_sales_dimensions(
            self.fact([(date(2026, 1, 1), 10, 1, "satis", 2, 10.0)]), p, s
        )
        self.assertEqual(m["product_matched_events"], 1)
        self.assertEqual(m["store_matched_events"], 1)
        self.assertEqual(joined.first()["kategori"], "gıda")
        self.assertEqual(joined.first()["sehir"], "Ankara")

    def test_null_product_id_is_missing_not_unknown(self):
        p, s = self.dims()
        _, m = join_sales_dimensions(
            self.fact([(date(2026, 1, 1), 10, None, "satis", 1, 1.0)]), p, s
        )
        self.assertEqual(m["missing_product_id"], 1)
        self.assertEqual(m["unmatched_product_id"], 0)

    def test_null_store_id_is_missing_not_unknown(self):
        p, s = self.dims()
        _, m = join_sales_dimensions(
            self.fact([(date(2026, 1, 1), None, 1, "satis", 1, 1.0)]), p, s
        )
        self.assertEqual(m["missing_store_id"], 1)
        self.assertEqual(m["unmatched_store_id"], 0)

    def test_unknown_product_is_separate_from_missing(self):
        p, s = self.dims()
        _, m = join_sales_dimensions(
            self.fact([(date(2026, 1, 1), 10, 999, "satis", 1, 1.0)]), p, s
        )
        self.assertEqual(m["missing_product_id"], 0)
        self.assertEqual(m["unmatched_product_id"], 1)

    def test_unknown_store_is_separate_from_missing(self):
        p, s = self.dims()
        _, m = join_sales_dimensions(
            self.fact([(date(2026, 1, 1), 999, 1, "satis", 1, 1.0)]), p, s
        )
        self.assertEqual(m["missing_store_id"], 0)
        self.assertEqual(m["unmatched_store_id"], 1)

    def test_duplicate_product_key_fails_before_join(self):
        p, s = self.dims(products=[
            (1, "gıda", "m1", Decimal("2.50")),
            (1, "gıda", "m1", Decimal("2.50")),
        ])
        with self.assertRaisesRegex(ValueError, "ürün boyutu.*duplicate_key=1"):
            join_sales_dimensions(
                self.fact([(date(2026, 1, 1), 10, 1, "satis", 1, 1.0)]), p, s
            )

    def test_duplicate_store_key_fails_before_join(self):
        p, s = self.dims(stores=[(10, "Ankara", 500), (10, "Ankara", 500)])
        with self.assertRaisesRegex(ValueError, "mağaza boyutu.*duplicate_key=1"):
            join_sales_dimensions(
                self.fact([(date(2026, 1, 1), 10, 1, "satis", 1, 1.0)]), p, s
            )

    def test_join_preserves_rows_and_gold_group_count(self):
        p, s = self.dims()
        f = self.fact([
            (date(2026, 1, 1), 10, 1, "satis", 2, 10.0),
            (date(2026, 1, 1), 10, 1, "iade", 1, 10.0),
            (date(2026, 1, 1), 20, 2, "stok_girisi", 4, 5.0),
        ])
        joined, m = join_sales_dimensions(f, p, s)
        baseline_groups = f.groupBy("tarih", "magaza_id", "urun_id").count().count()
        dim_gold = build_dimension_sales_gold(joined)
        self.assertEqual(m["events_before_join"], m["events_after_join"])
        self.assertEqual(dim_gold.count(), baseline_groups)
        self.assertEqual(dim_gold.agg(F.sum("olay_sayisi")).first()[0], 3)

    def movement_total(self, kind):
        f = self.fact([(date(2026, 1, 1), 10, 1, kind, 3, 1.0)])
        return build_stock_movements(f).agg(F.sum("net_stok_hareketi")).first()[0]

    def test_sale_is_negative_stock_movement(self):
        self.assertEqual(self.movement_total("satis"), -3)

    def test_return_is_positive_stock_movement(self):
        self.assertEqual(self.movement_total("iade"), 3)

    def test_stock_entry_is_positive_stock_movement(self):
        self.assertEqual(self.movement_total("stok_girisi"), 3)

    def test_starting_stock_remains_product_grain(self):
        schema = T.StructType([
            T.StructField("urun_id", T.IntegerType(), True),
            T.StructField("baslangic_stok", T.IntegerType(), True),
        ])
        stock = self.spark.createDataFrame([(1, 10), (2, 20)], schema)
        result = validate_starting_stock(stock)
        self.assertEqual(result.columns, ["urun_id", "baslangic_stok"])
        self.assertEqual(result.count(), 2)
        self.assertEqual(result.select("urun_id").distinct().count(), 2)

    def test_null_or_duplicate_dimension_key_is_rejected(self):
        schema = T.StructType([T.StructField("id", T.IntegerType(), True)])
        with self.assertRaisesRegex(ValueError, "null=1"):
            validate_dimension(self.spark.createDataFrame([(None,)], schema), "id", "fixture")
        with self.assertRaisesRegex(ValueError, "duplicate_key=1"):
            validate_dimension(self.spark.createDataFrame([(1,), (1,)], schema), "id", "fixture")


if __name__ == "__main__":
    unittest.main(verbosity=2)
