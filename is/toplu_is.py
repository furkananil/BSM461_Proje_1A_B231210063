# -*- coding: utf-8 -*-
"""Satış verisi için parametreli batch ve yeniden işleme hattı.

Örnekler (toplu ve akış ayrı üretim çalıştırmalarıdır):
  docker compose exec spark spark-submit is/toplu_is.py --input toplu
  docker compose exec spark spark-submit is/toplu_is.py --input bronze
  docker compose exec spark spark-submit is/toplu_is.py --input bronze \
    --bronze-path s3a://islenmis/_test/bronze-batch/<run-id>/bronze/ \
    --output-prefix s3a://tablolar/_test/bronze-batch/<run-id>

Varsayılan yollar mevcut üretim davranışını korur. Test için --output-prefix, yalnızca
s3a://tablolar/_test/bronze-batch/<run-id> altında karantina/Silver/Gold yazar.
"""
import argparse
import re
import time

from pyspark.sql import SparkSession, functions as F, types as T


HAM_TOPLU = "s3a://ham/satis/"
BRONZE_AKIS = "s3a://islenmis/bronze_akis/satis/"
KARANTINA = "s3a://islenmis/karantina/satis/"
SILVER = "s3a://tablolar/satis/silver"
GOLD = "s3a://tablolar/satis/gold"

# Üreticinin satış JSONL sözleşmesi. `_corrupt_record`, bozuk JSON veya tipe
# çevrilemeyen değerleri kaybetmeden karantinaya ayırmamıza imkân verir.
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


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input", required=True, choices=["toplu", "bronze"],
                    help="toplu: ham/satis; bronze: islenmis/bronze_akis/satis")
    ap.add_argument("--bronze-path", default=BRONZE_AKIS,
                    help=f"bronze girdisinin yolu (varsayılan: {BRONZE_AKIS})")
    ap.add_argument("--output-prefix",
                    help="izole test çıktısı; yalnızca s3a://tablolar/_test/bronze-batch/<run-id> kabul edilir")
    args = ap.parse_args()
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
        quarantine, silver_path, gold_path = KARANTINA, SILVER, GOLD

    spark = (SparkSession.builder.appName(f"satis-batch-{args.input}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()

    raw = (spark.read.schema(SATIS_SEMASI)
           .option("mode", "PERMISSIVE")
           .option("columnNameOfCorruptRecord", "_corrupt_record")
           .json(source)
           .withColumn("_kaynak_dosyasi", F.input_file_name()))

    parsed = (raw
        .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
        .withColumn("tarih", F.to_date("olay_zamani")))

    # Her kayıt için tek ve raporlanabilir doğrulama açıklaması.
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

    # siparis_id üretici tarafından olay kimliği olarak verilir. Payload
    # alanları, farklı üretim çalıştırmalarında sayaç yeniden başlarsa farklı
    # gerçek olayların yanlışlıkla birleşmesini engeller; birebir tekrarlar
    # (toplu dosyada veya akış Bronze arşivinde) aynı imzaya sahip olur.
    event_key = ["siparis_id", "olay_zamani", "magaza_id", "urun_id",
                 "adet", "birim_fiyat", "tur"]
    source_count = assessed.count()
    invalid_count = invalid.count()
    valid_pre_dedup_count = valid.count()
    valid = valid.dropDuplicates(event_key)
    valid_count = valid.count()
    invalid.write.format("delta").mode("overwrite").save(quarantine)

    silver = valid.drop("_dogrulama_hatalari", "_kaynak_dosyasi")
    print("=== Silver fiziksel plan ===")
    silver.explain("formatted")
    silver.write.format("delta").mode("overwrite").partitionBy("tarih").save(silver_path)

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
    gold_metrics = gold.agg(
        F.count("*").alias("gold_grup_sayisi"),
        F.sum("olay_sayisi").alias("gold_olay_sayisi"),
    ).first()
    gold_count, gold_event_count = gold_metrics[0], gold_metrics[1]
    gold.write.format("delta").mode("overwrite").partitionBy("tarih").save(gold_path)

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
