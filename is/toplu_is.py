# -*- coding: utf-8 -*-
"""Parametreli batch ve yeniden işleme hattı."""
import argparse
import math
import re
import time

from pyspark.sql import SparkSession, functions as F, types as T


HAM_TOPLU = "s3a://ham/satis/"
BRONZE_AKIS = "s3a://islenmis/bronze_akis/satis/"
KARANTINA = "s3a://islenmis/karantina/satis/"
SILVER = "s3a://tablolar/satis/silver"
GOLD = "s3a://tablolar/satis/gold"
URUNLER = "s3a://ham/boyut/satis/urunler.csv"
MAGAZALAR = "s3a://ham/boyut/satis/magazalar.csv"
BASLANGIC_STOK = "s3a://ham/satis_baslangic_stok.csv"

SATIS_SEMASI = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("siparis_id", T.StringType(), True),
    T.StructField("magaza_id", T.IntegerType(), True),
    T.StructField("urun_id", T.IntegerType(), True),
    T.StructField("adet", T.IntegerType(), True),
    T.StructField("birim_fiyat", T.DoubleType(), True),
    T.StructField("tur", T.StringType(), True),
    T.StructField("_corrupt_record", T.StringType(), True),
])
URUN_SEMASI = T.StructType([
    T.StructField("urun_id", T.IntegerType(), True),
    T.StructField("kategori", T.StringType(), True),
    T.StructField("marka", T.StringType(), True),
    T.StructField("birim_maliyet", T.DecimalType(12, 2), True),
])
MAGAZA_SEMASI = T.StructType([
    T.StructField("magaza_id", T.IntegerType(), True),
    T.StructField("sehir", T.StringType(), True),
    T.StructField("metrekare", T.IntegerType(), True),
])
BASLANGIC_STOK_SEMASI = T.StructType([
    T.StructField("urun_id", T.IntegerType(), True),
    T.StructField("baslangic_stok", T.IntegerType(), True),
])


def validate_dimension(df, key, label):
    null_count = df.filter(F.col(key).isNull()).count()
    duplicate_key_count = (
        df.groupBy(key).count()
        .filter(F.col(key).isNotNull() & (F.col("count") > 1)).count()
    )
    if null_count or duplicate_key_count:
        raise ValueError(
            f"{label} anahtar doğrulaması başarısız: "
            f"null={null_count}, duplicate_key={duplicate_key_count}"
        )
    return df


def validate_starting_stock(stock):
    validate_dimension(stock, "urun_id", "başlangıç stoku")
    invalid_count = stock.filter(
        F.col("baslangic_stok").isNull() | (F.col("baslangic_stok") < 0)
    ).count()
    if invalid_count:
        raise ValueError(f"başlangıç stoku null/negatif kayıt sayısı: {invalid_count}")
    return stock.select("urun_id", "baslangic_stok")


def read_dimension_csv(spark, path, schema, key, label):
    df = (spark.read.option("header", True).option("mode", "FAILFAST")
          .schema(schema).csv(path))
    return validate_dimension(df, key, label)


def read_starting_stock(spark):
    stock = (spark.read.option("header", True).option("mode", "FAILFAST")
             .schema(BASLANGIC_STOK_SEMASI).csv(BASLANGIC_STOK))
    return validate_starting_stock(stock)


def join_sales_dimensions(silver, products, stores):
    products = validate_dimension(products, "urun_id", "ürün boyutu")
    stores = validate_dimension(stores, "magaza_id", "mağaza boyutu")
    product_lookup = products.select(
        "urun_id", "kategori", "marka", "birim_maliyet",
        F.lit(True).alias("_urun_dim_eslesti"),
    )
    store_lookup = stores.select(
        "magaza_id", "sehir", "metrekare",
        F.lit(True).alias("_magaza_dim_eslesti"),
    )
    joined = (silver.join(product_lookup, on="urun_id", how="left")
              .join(store_lookup, on="magaza_id", how="left"))
    before = silver.count()
    after = joined.count()
    if before != after:
        raise AssertionError(
            f"dimension join satır sayısını değiştirdi: silver={before}, join={after}"
        )
    m = joined.agg(
        F.count("*").alias("events_after_join"),
        F.sum(F.when(F.col("_urun_dim_eslesti").isNotNull(), 1).otherwise(0)).alias("product_matched_events"),
        F.sum(F.when(F.col("urun_id").isNull(), 1).otherwise(0)).alias("missing_product_id"),
        F.sum(F.when(F.col("urun_id").isNotNull() & F.col("_urun_dim_eslesti").isNull(), 1).otherwise(0)).alias("unmatched_product_id"),
        F.sum(F.when(F.col("_magaza_dim_eslesti").isNotNull(), 1).otherwise(0)).alias("store_matched_events"),
        F.sum(F.when(F.col("magaza_id").isNull(), 1).otherwise(0)).alias("missing_store_id"),
        F.sum(F.when(F.col("magaza_id").isNotNull() & F.col("_magaza_dim_eslesti").isNull(), 1).otherwise(0)).alias("unmatched_store_id"),
    ).first()
    metrics = {key: int(value or 0) for key, value in m.asDict().items()}
    metrics["events_before_join"] = before
    return joined, metrics


def build_dimension_sales_gold(joined):
    return (joined.groupBy(
        "tarih", "magaza_id", "urun_id", "kategori", "marka",
        "birim_maliyet", "sehir", "metrekare",
    ).agg(
        F.count("*").alias("olay_sayisi"),
        F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adedi"),
        F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"),
        F.sum(F.when(F.col("tur") == "stok_girisi", F.col("adet")).otherwise(0)).alias("stok_giris_adedi"),
        F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat")).otherwise(0.0)).alias("brut_satis_tutari"),
    ))


def build_stock_movements(silver):
    net = (F.when(F.col("tur") == "satis", -F.col("adet"))
           .when(F.col("tur").isin("iade", "stok_girisi"), F.col("adet"))
           .otherwise(F.lit(0)))
    return (silver.groupBy("tarih", "magaza_id", "urun_id")
            .agg(F.sum(net).cast("long").alias("net_stok_hareketi")))


def gold_totals(gold):
    row = gold.agg(
        F.count("*").alias("gold_grup_sayisi"),
        F.coalesce(F.sum("olay_sayisi"), F.lit(0)).alias("olay_sayisi"),
        F.coalesce(F.sum("satis_adedi"), F.lit(0)).alias("satis_adedi"),
        F.coalesce(F.sum("iade_adedi"), F.lit(0)).alias("iade_adedi"),
        F.coalesce(F.sum("stok_giris_adedi"), F.lit(0)).alias("stok_giris_adedi"),
        F.coalesce(F.sum("brut_satis_tutari"), F.lit(0.0)).alias("brut_satis_tutari"),
    ).first()
    return row.asDict()


def assert_gold_metrics_match(base, dimension):
    for key in ("gold_grup_sayisi", "olay_sayisi", "satis_adedi",
                "iade_adedi", "stok_giris_adedi"):
        if base[key] != dimension[key]:
            raise AssertionError(
                f"Gold metrik mutabakatı başarısız ({key}): "
                f"base={base[key]}, dimension={dimension[key]}"
            )
    if not math.isclose(
        float(base["brut_satis_tutari"]),
        float(dimension["brut_satis_tutari"]),
        rel_tol=1e-12,
        abs_tol=1e-6,
    ):
        raise AssertionError(
            "Gold metrik mutabakatı başarısız (brut_satis_tutari): "
            f"base={base['brut_satis_tutari']}, "
            f"dimension={dimension['brut_satis_tutari']}"
        )


def stock_movement_totals(silver, movements):
    rows = {r["tur"]: int(r["adet_toplam"] or 0) for r in
            silver.groupBy("tur").agg(F.sum("adet").alias("adet_toplam")).collect()}
    expected = -rows.get("satis", 0) + rows.get("iade", 0) + rows.get("stok_girisi", 0)
    actual = int(movements.agg(
        F.coalesce(F.sum("net_stok_hareketi"), F.lit(0)).alias("net")
    ).first()["net"])
    if expected != actual:
        raise AssertionError(
            f"stok hareketi işaret mutabakatı başarısız: beklenen={expected}, gerçek={actual}"
        )
    return rows, expected


def require_empty_output_prefix(spark, prefix):
    path = spark._jvm.org.apache.hadoop.fs.Path(prefix)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(path):
        raise FileExistsError(
            "with-dimensions güvenliği: çıktı prefix'i zaten mevcut; "
            f"overwrite engellendi: {prefix}"
        )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input", required=True, choices=["toplu", "bronze"],
                    help="toplu: ham/satis; bronze: islenmis/bronze_akis/satis")
    ap.add_argument("--bronze-path", default=BRONZE_AKIS,
                    help=f"bronze girdisinin yolu (varsayılan: {BRONZE_AKIS})")
    ap.add_argument("--output-prefix",
                    help="izole test çıktısı; yalnızca s3a://tablolar/_test/bronze-batch/<run-id> kabul edilir")
    ap.add_argument("--with-dimensions", action="store_true",
                    help="boş ve benzersiz test prefix'ine dimension Gold ve stok tablolarını ekle")
    args = ap.parse_args()

    if args.with_dimensions and not args.output_prefix:
        ap.error("--with-dimensions için yeni ve izole --output-prefix zorunludur")

    source = HAM_TOPLU if args.input == "toplu" else args.bronze_path
    if args.output_prefix:
        prefix = args.output_prefix.rstrip("/")
        allowed_root = "s3a://tablolar/_test/bronze-batch/"
        run_id = prefix[len(allowed_root):] if prefix.startswith(allowed_root) else ""
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", run_id):
            ap.error("--output-prefix, s3a://tablolar/_test/bronze-batch/<run-id> biçiminde benzersiz bir run-id içermeli")
        quarantine = f"{prefix}/quarantine"
        silver_path = f"{prefix}/silver"
        gold_path = f"{prefix}/gold"
    else:
        prefix = None
        quarantine, silver_path, gold_path = KARANTINA, SILVER, GOLD

    spark = (SparkSession.builder.appName(f"satis-batch-{args.input}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()

    if args.with_dimensions:
        require_empty_output_prefix(spark, prefix)
        gold_satis_dim_path = f"{prefix}/gold_satis_dim"
        gold_stok_hareketi_path = f"{prefix}/gold_stok_hareketi"
        gold_stok_baslangic_path = f"{prefix}/gold_stok_baslangic"
        write_mode = "errorifexists"
    else:
        gold_satis_dim_path = gold_stok_hareketi_path = gold_stok_baslangic_path = None
        write_mode = "overwrite"

    raw = (spark.read.schema(SATIS_SEMASI)
           .option("mode", "PERMISSIVE")
           .option("columnNameOfCorruptRecord", "_corrupt_record")
           .json(source)
           .withColumn("_kaynak_dosyasi", F.input_file_name()))
    parsed = (raw.withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
              .withColumn("tarih", F.to_date("olay_zamani")))
    checks = [
        (F.col("_corrupt_record").isNotNull(), "bozuk_json_veya_tip"),
        (F.col("olay_zamani").isNull(), "olay_zamani_eksik_veya_gecersiz"),
        (F.col("siparis_id").isNull() | (F.trim("siparis_id") == ""), "siparis_id_eksik"),
        (F.col("magaza_id").isNull() | (F.col("magaza_id") <= 0), "magaza_id_gecersiz"),
        (F.col("urun_id").isNull() | (F.col("urun_id") <= 0), "urun_id_gecersiz"),
        (F.col("adet").isNull() | (F.col("adet") <= 0), "adet_gecersiz"),
        (F.col("birim_fiyat").isNull() | F.isnan("birim_fiyat") |
         (F.col("birim_fiyat") < 0), "birim_fiyat_gecersiz"),
        (~F.col("tur").isin("satis", "iade", "stok_girisi") | F.col("tur").isNull(),
         "tur_gecersiz"),
    ]
    reasons = F.concat_ws(",", *[
        F.when(condition, F.lit(reason)) for condition, reason in checks
    ])
    assessed = parsed.withColumn("_dogrulama_hatalari", reasons)
    invalid = assessed.filter(F.col("_dogrulama_hatalari") != "")
    valid = assessed.filter(F.col("_dogrulama_hatalari") == "").drop("_corrupt_record")
    event_key = ["siparis_id", "olay_zamani", "magaza_id", "urun_id",
                 "adet", "birim_fiyat", "tur"]
    source_count = assessed.count()
    invalid_count = invalid.count()
    valid_pre_dedup_count = valid.count()
    valid = valid.dropDuplicates(event_key)
    valid_count = valid.count()
    silver = valid.drop("_dogrulama_hatalari", "_kaynak_dosyasi")

    if args.with_dimensions:
        products = read_dimension_csv(spark, URUNLER, URUN_SEMASI, "urun_id", "ürün boyutu")
        stores = read_dimension_csv(spark, MAGAZALAR, MAGAZA_SEMASI, "magaza_id", "mağaza boyutu")
        starting_stock = read_starting_stock(spark)
        joined, join_metrics = join_sales_dimensions(silver, products, stores)
        gold_satis_dim = build_dimension_sales_gold(joined)
        gold_stok_hareketi = build_stock_movements(silver)
        starting_stock_count = starting_stock.count()
        movement_by_type, expected_net_movement = stock_movement_totals(silver, gold_stok_hareketi)
    else:
        join_metrics = movement_by_type = None
        expected_net_movement = None

    print("=== Silver fiziksel plan ===")
    silver.explain("formatted")

    gold = (silver.groupBy("tarih", "magaza_id", "urun_id")
        .agg(
            F.count("*").alias("olay_sayisi"),
            F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adedi"),
            F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"),
            F.sum(F.when(F.col("tur") == "stok_girisi", F.col("adet")).otherwise(0)).alias("stok_giris_adedi"),
            F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat")).otherwise(0.0)).alias("brut_satis_tutari"),
        ))
    print("=== Gold fiziksel plan ===")
    gold.explain("formatted")
    base_gold_totals = gold_totals(gold)
    gold_count = base_gold_totals["gold_grup_sayisi"]
    gold_event_count = base_gold_totals["olay_sayisi"]

    if args.with_dimensions:
        dimension_gold_totals = gold_totals(gold_satis_dim)
        assert_gold_metrics_match(base_gold_totals, dimension_gold_totals)

    if args.with_dimensions:
        print("=== Dimension'lı Gold fiziksel plan ===")
        gold_satis_dim.explain("formatted")
        print("=== Stok hareketi fiziksel plan ===")
        gold_stok_hareketi.explain("formatted")

    invalid.write.format("delta").mode(write_mode).save(quarantine)
    silver.write.format("delta").mode(write_mode).partitionBy("tarih").save(silver_path)
    gold.write.format("delta").mode(write_mode).partitionBy("tarih").save(gold_path)

    if args.with_dimensions:
        gold_satis_dim.write.format("delta").mode(write_mode).partitionBy("tarih").save(gold_satis_dim_path)
        gold_stok_hareketi.write.format("delta").mode(write_mode).partitionBy("tarih").save(gold_stok_hareketi_path)
        starting_stock.write.format("delta").mode(write_mode).save(gold_stok_baslangic_path)
        print("=== Dimension join ölçümleri ===")
        for key in ("events_before_join", "events_after_join", "product_matched_events",
                    "missing_product_id", "unmatched_product_id", "store_matched_events",
                    "missing_store_id", "unmatched_store_id"):
            print(f"{key}: {join_metrics[key]:,}")
        print(f"Dimension Gold grupları: {dimension_gold_totals['gold_grup_sayisi']:,}")
        print(f"Dimension Gold olay toplamı: {dimension_gold_totals['olay_sayisi']:,}")
        print(f"Gold metrikleri mutabakatı: OK")
        print(f"Stok satış adedi (negatif hareket): {-movement_by_type.get('satis', 0):,}")
        print(f"Stok iade adedi (pozitif hareket): {movement_by_type.get('iade', 0):,}")
        print(f"Stok girişi adedi (pozitif hareket): {movement_by_type.get('stok_girisi', 0):,}")
        print(f"Net stok hareketi toplamı: {expected_net_movement:,}")
        print(f"Başlangıç stok satırları: {starting_stock_count:,} (ürün grain; kapanış bakiyesi değildir)")
        print(f"gold_satis_dim: {gold_satis_dim_path}")
        print(f"gold_stok_hareketi: {gold_stok_hareketi_path}")
        print(f"gold_stok_baslangic: {gold_stok_baslangic_path}")

    print(f"Kaynak kayıtları: {source_count:,}")
    print(f"Geçersiz/karantina kayıtları: {invalid_count:,} -> {quarantine}")
    print(f"Geçerli, tekilleştirme öncesi: {valid_pre_dedup_count:,}")
    print(f"Tekilleştirilmiş Silver olayları: {valid_count:,}")
    print(f"Gold grupları: {gold_count:,}")
    print(f"Gold olay toplamı: {gold_event_count:,}")
    print(f"Girdi: {source}")
    print(f"Silver: {silver_path}")
    print(f"Gold: {gold_path}")
    print(f"Geçen süre: {time.time() - t0:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
