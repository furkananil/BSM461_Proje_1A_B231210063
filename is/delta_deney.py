# -*- coding: utf-8 -*-
"""Z7 — tablo biçimi deneyleri: iki sürüm, zaman yolculuğu, yarıda kesilen yazma (Delta ↔ çıplak Parquet).

  spark-submit is/delta_deney.py --mod hazirla      # v0: son gün hariç Silver · v1: son gün eklenir (ikinci yazma)
  spark-submit is/delta_deney.py --mod yaz-delta    # büyük overwrite; çalışırken öldürülür (deneyler.ps1)
  spark-submit is/delta_deney.py --mod yaz-parquet  # aynı yazma çıplak Parquet klasörüne
  spark-submit is/delta_deney.py --mod incele       # geçmiş, versionAsOf, iki hedefin durumu
"""
import argparse, time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--mod", required=True, choices=["hazirla", "yaz-delta", "yaz-parquet", "incele"])
ap.add_argument("--silver", default="s3a://tablolar/satis/silver")
ap.add_argument("--delta", default="s3a://tablolar/satis/deney_atomik")
ap.add_argument("--parquet", default="s3a://islenmis/deney_atomik_parquet")
a = ap.parse_args()
spark = (SparkSession.builder.appName(f"delta-deney-{a.mod}")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
silver = spark.read.format("delta").load(a.silver)


def buyuk():
    # Yazmayı uzatmak için çok sayıda dosya: kesmeye zaman kalsın
    return silver.withColumn("deney_zamani", F.current_timestamp()).repartition(96)


def dosyalar(yol):
    p = spark._jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return None
    it, adet, success = fs.listFiles(p, True), 0, False
    while it.hasNext():
        ad = it.next().getPath().getName()
        adet += ad.endswith(".parquet")
        success |= ad == "_SUCCESS"
    return adet, success


if a.mod == "hazirla":
    son = silver.agg(F.max("tarih")).first()[0]
    silver.filter(F.col("tarih") < son).write.format("delta").mode("overwrite").partitionBy("tarih").save(a.delta)
    print(f"v0 yazıldı: {son} hariç", flush=True)
    silver.filter(F.col("tarih") == son).write.format("delta").mode("append").partitionBy("tarih").save(a.delta)
    print(f"v1 yazıldı: {son} eklendi (ikinci yazma)", flush=True)
    silver.write.mode("overwrite").parquet(a.parquet)
    print("Parquet karşılaştırma klasörü hazır", flush=True)
elif a.mod in ("yaz-delta", "yaz-parquet"):
    print("YAZMA_BASLADI", time.strftime("%H:%M:%S"), flush=True)
    if a.mod == "yaz-delta":
        buyuk().write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(a.delta)
    else:
        buyuk().write.mode("overwrite").parquet(a.parquet)
    print("YAZMA_BITTI (kesilmedi!)", time.strftime("%H:%M:%S"), flush=True)
else:
    print("=== Delta geçmişi ===")
    spark.sql(f"DESCRIBE HISTORY delta.`{a.delta}`").select(
        "version", "timestamp", "operation", "operationParameters.mode",
        "operationMetrics.numOutputRows").orderBy("version").show(truncate=False)
    print(f"Delta güncel sürüm satır: {spark.read.format('delta').load(a.delta).count():,}")
    print(f"Delta versionAsOf=0 satır: {spark.read.format('delta').option('versionAsOf', 0).load(a.delta).count():,}")
    print(f"Delta versionAsOf=1 satır: {spark.read.format('delta').option('versionAsOf', 1).load(a.delta).count():,}")
    print(f"Silver satır (referans): {silver.count():,}")
    d = dosyalar(a.delta)
    print(f"Delta klasöründeki parquet dosyası (log'da olmayan yarım dosyalar dahil): {d[0]}")
    p = dosyalar(a.parquet)
    print(f"Parquet klasörü: {p[0]} dosya · _SUCCESS var mı: {p[1]}")
    try:
        print(f"Parquet okunan satır: {spark.read.parquet(a.parquet).count():,}")
    except Exception as e:
        print(f"Parquet okunamadı: {type(e).__name__}: {str(e)[:300]}")
spark.stop()
