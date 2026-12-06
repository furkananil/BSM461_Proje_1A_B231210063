# -*- coding: utf-8 -*-
"""Satış verisi için parametreli batch ve yeniden işleme hattı.

Örnekler (toplu ve akış ayrı üretim çalıştırmalarıdır):
  docker compose exec spark spark-submit is/toplu_is.py --input toplu
  docker compose exec spark spark-submit is/toplu_is.py --input bronze

Her iki giriş de aynı Silver/Gold Delta tablolarını üretir. Komut her çalıştığında
seçilen girişin tam görüntüsüyle ortak tabloları yeniden oluşturur.
"""
import argparse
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
    args = ap.parse_args()
    source = HAM_TOPLU if args.input == "toplu" else BRONZE_AKIS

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
    valid = valid.dropDuplicates(event_key)

    invalid_count = invalid.count()
    valid_count = valid.count()
    invalid.write.format("delta").mode("overwrite").save(KARANTINA)

    silver = valid.drop("_dogrulama_hatalari", "_kaynak_dosyasi")
    silver.write.format("delta").mode("overwrite").partitionBy("tarih").save(SILVER)

    gold = (silver.groupBy("tarih", "magaza_id", "urun_id")
        .agg(
            F.count("*").alias("olay_sayisi"),
            F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adedi"),
            F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"),
            F.sum(F.when(F.col("tur") == "stok_girisi", F.col("adet")).otherwise(0)).alias("stok_giris_adedi"),
            F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat")).otherwise(0.0)).alias("brut_satis_tutari"),
        ))
    gold.write.format("delta").mode("overwrite").partitionBy("tarih").save(GOLD)

    print(f"Girdi: {source}")
    print(f"Tekilleştirilmiş Silver olayları: {valid_count:,}")
    print(f"Karantina kayıtları: {invalid_count:,} -> {KARANTINA}")
    print(f"Silver: {SILVER}")
    print(f"Gold: {GOLD}")
    print(f"Geçen süre: {time.time() - t0:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
