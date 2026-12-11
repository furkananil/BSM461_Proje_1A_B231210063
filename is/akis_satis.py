# -*- coding: utf-8 -*-
"""Şablon 2 akış hattı: Kafka 'satislar' → Spark Structured Streaming → Delta + MongoDB + Elasticsearch.

İki akış sorusu (aynı iş içinde iki sorgu):
  A1  Hangi ürünün stoku kritik eşiğin altına düştü?   (ürün başına birikimli stok, idempotent)
  A2  Mağaza başına saatlik ciro                       (1 saatlik olay-zamanı penceresi + watermark)

Ortak adımlar: JSON ayrıştırma → olay_zamani'na watermark → (siparis_id, olay_zamani) ile tekilleştirme.

Örnek:
  docker compose exec spark spark-submit is/akis_satis.py --etiket ana
  docker compose exec spark spark-submit is/akis_satis.py --etiket wm1dk --watermark "1 minute" --sure-sn 180

Kanıt çıktıları (kapsayıcıda /kit = deponun kökü):
  kanit/akis/<etiket>-ilerleme.jsonl   her mikro-yığının ilerleme ölçümleri (watermark'la atılan satırlar dahil)
  kanit/akis/<etiket>-yigin.jsonl      her stok yığınının gecikme ölçümleri (Kafka zamanı → sonuç)
"""
import argparse
import json
import os
import threading
import time
from urllib.request import Request, urlopen

from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True, help="deney adı; checkpoint ve tablo yolları bundan türetilir (a-z0-9-)")
ap.add_argument("--konu", default="satislar")
ap.add_argument("--watermark", default="35 minutes", help="senaryo: geç veri en fazla 30 dk → 35 dk")
ap.add_argument("--pencere", default="1 hour", help="A2 pencere boyu")
ap.add_argument("--tetik", default="10 seconds", help="mikro-yığın aralığı (uyarı süresi 30 sn)")
ap.add_argument("--kritik-esik", type=int, default=20, help="A1: anlık stok bu değerin altındaysa kritik")
ap.add_argument("--baslangic", default="latest", choices=["latest", "earliest"])
ap.add_argument("--sure-sn", type=int, default=0, help="N sn sonra sorguları durdur (0 = süresiz)")
ap.add_argument("--servis", default="http://araclar:8765", help="servis_sink_gateway adresi; 'yok' = yazma")
ap.add_argument("--kit", default="/kit")
ap.add_argument("--max-offsets", type=int, default=0, help="maxOffsetsPerTrigger (0 = sınırsız)")
a = ap.parse_args()

ETK = a.etiket
DELTA_KOK = f"s3a://tablolar/satis/akis/{ETK}"
CKPT_KOK = f"s3a://islenmis/_checkpoint/akis_satis/{ETK}"
HAREKET = f"{DELTA_KOK}/stok_hareket"
OZET = f"{DELTA_KOK}/yigin_ozet"
BASLANGIC_STOK = "s3a://ham/satis_baslangic_stok.csv"
KANIT = os.path.join(a.kit, "kanit", "akis")
os.makedirs(KANIT, exist_ok=True)

spark = (SparkSession.builder.appName(f"akis-satis-{ETK}")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

baslangic = {r["urun_id"]: r["baslangic_stok"] for r in
             spark.read.option("header", True).schema("urun_id INT, baslangic_stok INT")
             .csv(BASLANGIC_STOK).collect()}
print(f"Başlangıç stoğu: {len(baslangic)} ürün", flush=True)


def servise_yaz(servis, hedef, belgeler):
    """Gateway üzerinden toplu upsert (Mongo ReplaceOne / ES _id) → yeniden yazma idempotenttir."""
    if a.servis == "yok" or not belgeler:
        return
    for i in range(0, len(belgeler), 4000):
        parca = [dict(d, test_run=hedef) for d in belgeler[i:i + 4000]]
        body = json.dumps(parca, ensure_ascii=False, default=str).encode("utf-8")
        req = Request(f"{a.servis}/{servis}/{hedef}", data=body,
                      headers={"Content-Type": "application/json"}, method="POST")
        with urlopen(req, timeout=30) as r:
            sonuc = json.loads(r.read())
            if sonuc.get("accepted") != len(parca):
                raise RuntimeError(f"servis yazımı eksik: {sonuc}")


okunan = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:29092")
          .option("subscribe", a.konu)
          .option("startingOffsets", a.baslangic)
          .option("failOnDataLoss", "false"))
if a.max_offsets:
    okunan = okunan.option("maxOffsetsPerTrigger", a.max_offsets)
ham = okunan.load()

SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"
olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.col("timestamp").alias("kafka_zamani"))
           .select("o.*", "kafka_zamani")
           .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
           # Kirli kayıtlar (Z10): zaman/kimlik/ürün/adet eksik olanlar sayıma girmez
           .filter(F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull()
                   & F.col("urun_id").isNotNull() & F.col("magaza_id").isNotNull()
                   & (F.col("adet") > 0) & F.col("tur").isin("satis", "iade", "stok_girisi"))
           .withWatermark("olay_zamani", a.watermark)
           # Üretici bazı olayları iki kez gönderir: tekrarlar sayıma bir kez girer (H3 idempotentlik)
           .dropDuplicates(["siparis_id", "olay_zamani"]))

# ── A1: kritik stok ──────────────────────────────────────────────────────
NET = (F.when(F.col("tur") == "satis", -F.col("adet"))
       .otherwise(F.col("adet")))     # iade ve stok_girisi stoğu artırır


def stok_yigini(df, batch_id):
    t0 = time.time()
    df = df.cache()
    n = df.count()
    if n == 0:
        df.unpersist()
        return
    hareket = (df.groupBy("urun_id")
               .agg(F.sum(NET).cast("long").alias("net"), F.count("*").alias("olay_sayisi"))
               .withColumn("batch_id", F.lit(batch_id)))
    # Delta'ya idempotent ekleme: aynı (txnAppId, txnVersion) ikinci kez yazılmaz → yeniden başlatmada çift sayım yok
    (hareket.write.format("delta").mode("append")
     .option("txnAppId", f"stok-{ETK}").option("txnVersion", batch_id).save(HAREKET))
    gec = df.select(
        (F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("kafka_zamani")).alias("g"),
        (F.unix_timestamp("kafka_zamani") - F.unix_timestamp("olay_zamani")).alias("olay_gecikmesi"),
    ).agg(F.expr("percentile_approx(g, 0.5)").alias("p50"),
          F.expr("percentile_approx(g, 0.95)").alias("p95"), F.max("g").alias("mx"),
          F.sum(F.when(F.col("olay_gecikmesi") > 30, 1).otherwise(0)).alias("gec_olay")).first()
    (spark.createDataFrame([(batch_id, n, int(gec["gec_olay"] or 0))], "batch_id LONG, tekil_olay LONG, gec_olay LONG")
     .write.format("delta").mode("append")
     .option("txnAppId", f"ozet-{ETK}").option("txnVersion", batch_id).save(OZET))
    # Anlık stok = başlangıç + bütün yığınların net hareketi
    toplamlar = {r["urun_id"]: int(r["t"]) for r in spark.read.format("delta").load(HAREKET)
                 .groupBy("urun_id").agg(F.sum("net").alias("t")).collect()}
    simdi = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    belgeler, kritik = [], 0
    for u, b in baslangic.items():
        anlik = b + toplamlar.get(u, 0)
        k = anlik < a.kritik_esik
        kritik += k
        belgeler.append({"doc_id": f"{ETK}:{u}", "etiket": ETK, "urun_id": u, "baslangic_stok": b,
                         "net_hareket": toplamlar.get(u, 0), "anlik_stok": anlik, "kritik": bool(k),
                         "kritik_esik": a.kritik_esik, "guncelleme": simdi})
    servise_yaz("mongo", "satis-stok-anlik", belgeler)
    servise_yaz("elasticsearch", "satis-stok-anlik", belgeler)
    sure = time.time() - t0
    kayit = {"batch_id": batch_id, "zaman": simdi, "tekil_olay": n, "kritik_urun": kritik,
             "gecikme_kafka_sonuc_p50_s": gec["p50"], "gecikme_p95_s": gec["p95"], "gecikme_max_s": gec["mx"],
             "gec_olay_30sn_ustu": int(gec["gec_olay"] or 0), "yigin_isleme_s": round(sure, 3)}
    with open(os.path.join(KANIT, f"{ETK}-yigin.jsonl"), "a", encoding="utf-8") as f:
        f.write(json.dumps(kayit) + "\n")
    print(f"[A1] yığın {batch_id}: {n} tekil olay · kritik ürün {kritik} · gecikme p95 {gec['p95']} s · {sure:.1f} s", flush=True)
    df.unpersist()


q1 = (olaylar.writeStream.queryName(f"a1_stok_{ETK}").outputMode("append")
      .foreachBatch(stok_yigini)
      .option("checkpointLocation", f"{CKPT_KOK}/a1_stok")
      .trigger(processingTime=a.tetik).start())

# ── A2: mağaza başına saatlik ciro ───────────────────────────────────────
ciro = (olaylar.groupBy(F.window("olay_zamani", a.pencere).alias("p"), "magaza_id")
        .agg(F.round(F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat")).otherwise(0.0)), 2).alias("ciro"),
             F.count("*").alias("olay_sayisi"),
             F.sum(F.when(F.col("tur") == "satis", 1).otherwise(0)).alias("satis_olayi")))


def ciro_yigini(df, batch_id):
    # update modunda her yığın, değişen (pencere, mağaza) satırlarının SON hâlini verir → upsert idempotenttir
    satirlar = df.collect()
    belgeler = [{"doc_id": f"{ETK}:{r['magaza_id']}:{r['p']['start'].strftime('%Y%m%d%H%M')}", "etiket": ETK,
                 "magaza_id": r["magaza_id"], "pencere_baslangic": r["p"]["start"].strftime("%Y-%m-%dT%H:%M:%SZ"),
                 "pencere_bitis": r["p"]["end"].strftime("%Y-%m-%dT%H:%M:%SZ"), "ciro": r["ciro"],
                 "olay_sayisi": r["olay_sayisi"], "satis_olayi": r["satis_olayi"], "batch_id": batch_id}
                for r in satirlar]
    servise_yaz("mongo", "satis-ciro-saatlik", belgeler)
    servise_yaz("elasticsearch", "satis-ciro-saatlik", belgeler)
    if belgeler:
        print(f"[A2] yığın {batch_id}: {len(belgeler)} (pencere, mağaza) güncellendi", flush=True)


q2 = (ciro.writeStream.queryName(f"a2_ciro_{ETK}").outputMode("update")
      .foreachBatch(ciro_yigini)
      .option("checkpointLocation", f"{CKPT_KOK}/a2_ciro")
      .trigger(processingTime=a.tetik).start())

print(f"AKIS_BASLADI · etiket={ETK} · watermark={a.watermark} · pencere={a.pencere} · tetik={a.tetik}", flush=True)
print(f"Checkpoint: {CKPT_KOK} · Delta: {DELTA_KOK}", flush=True)


def izle():
    son = {}
    dosya = os.path.join(KANIT, f"{ETK}-ilerleme.jsonl")
    while any(q.isActive for q in (q1, q2)):
        for q in (q1, q2):
            p = q.lastProgress
            if p and son.get(q.name) != p["batchId"]:
                son[q.name] = p["batchId"]
                kayit = {"sorgu": q.name, "batchId": p["batchId"], "timestamp": p["timestamp"],
                         "numInputRows": p["numInputRows"],
                         "inputRowsPerSecond": p.get("inputRowsPerSecond"),
                         "processedRowsPerSecond": p.get("processedRowsPerSecond"),
                         "triggerExecution_ms": p["durationMs"].get("triggerExecution"),
                         "watermark": p.get("eventTime", {}).get("watermark"),
                         "durum": [{"op": s.get("operatorName"), "numRowsTotal": s.get("numRowsTotal"),
                                    "numRowsDroppedByWatermark": s.get("numRowsDroppedByWatermark"),
                                    "memoryUsedBytes": s.get("memoryUsedBytes")}
                                   for s in p.get("stateOperators", [])]}
                with open(dosya, "a", encoding="utf-8") as f:
                    f.write(json.dumps(kayit) + "\n")
        time.sleep(2)


threading.Thread(target=izle, daemon=True).start()

if a.sure_sn:
    time.sleep(a.sure_sn)
    print(f"{a.sure_sn} sn doldu, sorgular durduruluyor", flush=True)
    for q in (q1, q2):
        q.stop()
    time.sleep(3)
else:
    spark.streams.awaitAnyTermination()
