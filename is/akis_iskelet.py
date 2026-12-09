# -*- coding: utf-8 -*-
"""Kafka akışını konsola, pencere çıktısına veya kayıpsız Bronze arşivine yazar.

Satış Bronze arşivi ham Kafka payload'ını ve kaynak metaverisini saklar; pencere
hesaplamasına bağlı değildir ve ortak Silver/Gold tablolarına yazmaz.
"""
import argparse, json, re, time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3", "bronze", "mongo", "elasticsearch"],
                help="konsol: pencere sayımı · s3: pencere Parquet · bronze: ham Kafka arşivi · mongo/elasticsearch: test sink")
ap.add_argument("--konu", default=None, help="Kafka konusu (varsayılan şablona göre)")
ap.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"],
                help="checkpoint yokken başlangıç ofseti; yeniden başlatmada checkpoint kullanılır")
ap.add_argument("--bronze-yolu", default=None, help="Bronze Parquet yolu (varsayılan şablona göre)")
ap.add_argument("--checkpoint-yolu", default=None, help="akış checkpoint yolu (Bronze'dan ayrı)")
ap.add_argument("--hedef", default=None, help="servis deneyi için bsm461-test-* koleksiyon/index adı")
ap.add_argument("--sink-gateway", default="http://araclar:8765", help="dahili test sink gateway URLsi")
ap.add_argument("--tek-sefer", action="store_true",
                help="mevcut Kafka verisini availableNow ile işle ve çık (doğrulama için)")
a = ap.parse_args()

KONU = {"log": "web-loglari", "satis": "satislar", "iot": "sensorler", "haber": "haberler"}[a.sablon]
ANAHTAR = {"log": "ip", "satis": "urun_id", "iot": "sensor_id", "haber": "kaynak"}[a.sablon]
KONU = a.konu or KONU

# Şablonların alanları — Bronze yolu bu şemayı kullanmaz; raw_value baytları aynen korunur.
SEMA = {
    "log":   "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING",
    "satis": "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING",
    "iot":   "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE",
    "haber": "olay_zamani STRING, haber_id STRING, kaynak STRING, kategori STRING, baslik STRING, metin STRING",
}[a.sablon]

spark = SparkSession.builder.appName(f"akis-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Kafka'daki orijinal kayıt ve broker metaverisi. Bronze yazımı JSON parse etmez,
# filtrelemez veya tekilleştirmez; tekrarlar da ayrı Kafka ofsetleri olarak arşivlenir.
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", a.starting_offsets)
       .load())

if a.cikti == "bronze":
    varsayilan_yollar = {
        "satis": ("s3a://islenmis/bronze_akis/satis/", "s3a://islenmis/_checkpoint/satis/"),
        "log": ("s3a://islenmis/bronze_akis/log/", "s3a://islenmis/_checkpoint/log/"),
        "iot": ("s3a://islenmis/bronze_akis/iot/", "s3a://islenmis/_checkpoint/iot/"),
        "haber": ("s3a://islenmis/bronze_akis/haber/", "s3a://islenmis/_checkpoint/haber/"),
    }
    varsayilan_bronze, varsayilan_checkpoint = varsayilan_yollar[a.sablon]
    bronze_yolu = a.bronze_yolu or varsayilan_bronze
    checkpoint_yolu = a.checkpoint_yolu or varsayilan_checkpoint
    if bronze_yolu.rstrip("/") == checkpoint_yolu.rstrip("/"):
        ap.error("Bronze arşivi ve checkpoint farklı yollar olmalıdır")

    arsil = ham.select(
        F.col("value").alias("raw_value"),
        F.col("value").cast("string").alias("raw_payload"),
        F.col("key").alias("kafka_key"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("timestampType").alias("kafka_timestamp_type"),
        F.current_timestamp().alias("archived_at"),
    )
    print("Bronze streaming explain (formatted):")
    arsil.explain("formatted")
    yazici = (arsil.writeStream.format("parquet").outputMode("append")
              .option("path", bronze_yolu)
              .option("checkpointLocation", checkpoint_yolu))
    sorgu = yazici.trigger(availableNow=True).start() if a.tek_sefer else yazici.trigger(processingTime="30 seconds").start()
    print(f"Bronze arşivi: {bronze_yolu}")
    print(f"Checkpoint: {checkpoint_yolu}")
elif a.cikti in ("mongo", "elasticsearch"):
    if not a.hedef or not re.fullmatch(r"bsm461-test-[a-z0-9-]{1,80}", a.hedef):
        ap.error("--hedef zorunludur ve yalnızca bsm461-test-* adını kabul eder")
    if not a.checkpoint_yolu or not a.checkpoint_yolu.startswith("s3a://islenmis/_test/streaming/"):
        ap.error("servis checkpoint yolu s3a://islenmis/_test/streaming/ altında olmalıdır")
    hedef = (ham.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("value").cast("string").alias("raw_payload"),
    ).withColumn("doc_id", F.concat_ws(":", F.col("kafka_topic"), F.col("kafka_partition").cast("string"), F.col("kafka_offset").cast("string")))
      .withColumn("test_run", F.lit(a.hedef)))
    print(f"{a.cikti} sink explain (formatted):")
    hedef.explain("formatted")
    def sink_batch(batch_df, batch_id):
        docs = [json.loads(x) for x in batch_df.toJSON().collect()]
        if not docs:
            print(f"SINK_BATCH batch_id={batch_id} rows=0")
            return
        body = json.dumps(docs, ensure_ascii=False).encode("utf-8")
        request = Request(f"{a.sink_gateway.rstrip('/')}/{a.cikti}/{a.hedef}", data=body,
                          headers={"Content-Type": "application/json"}, method="POST")
        last_error = None
        for attempt in range(3):
            try:
                with urlopen(request, timeout=30) as response:
                    result = json.loads(response.read().decode("utf-8"))
                    if response.status != 200 or result.get("accepted") != len(docs):
                        raise RuntimeError(f"sink response mismatch: {result}")
                    print(f"SINK_BATCH batch_id={batch_id} rows={len(docs)} accepted={result['accepted']} upserted_or_matched={result.get('upserted_or_matched')} attempt={attempt + 1}")
                    return
            except (HTTPError, URLError, TimeoutError, RuntimeError) as exc:
                last_error = exc
                if attempt < 2:
                    time.sleep(0.5 * (2 ** attempt))
        raise RuntimeError(f"sink batch {batch_id} failed after 3 attempts: {last_error}")
    writer = (hedef.writeStream.outputMode("append").foreachBatch(sink_batch)
              .option("checkpointLocation", a.checkpoint_yolu))
    sorgu = writer.trigger(availableNow=True).start() if a.tek_sefer else writer.trigger(processingTime="30 seconds").start()
    print(f"Sink: {a.cikti} target={a.hedef}")
    print(f"Checkpoint: {a.checkpoint_yolu}")
else:
    olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                          F.col("timestamp").alias("islem_zamani"))
               .select("o.*", "islem_zamani")
               .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
    pencereli = (olaylar
                 .withWatermark("olay_zamani", "2 minutes")
                 .groupBy(F.window("olay_zamani", "1 minute"), F.col(ANAHTAR))
                 .agg(F.count("*").alias("olay_sayisi")))

    if a.cikti == "konsol":
        sorgu = (pencereli.writeStream.outputMode("update").format("console")
                 .option("truncate", False).option("numRows", 20)
                 .trigger(processingTime="10 seconds").start())
    else:
        sorgu = (pencereli.writeStream.outputMode("append").format("parquet")
                 .option("path", f"s3a://islenmis/akis/{a.sablon}/")
                 .option("checkpointLocation", f"s3a://islenmis/_checkpoint/{a.sablon}/")
                 .trigger(processingTime="30 seconds").start())

sorgu.awaitTermination()
