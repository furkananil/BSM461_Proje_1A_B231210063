# -*- coding: utf-8 -*-
"""Akış deneyi mutabakatı: Delta'daki tekil olay sayısı ↔ üreticinin gönderdiği ↔ watermark'la atılan.

  docker compose exec spark spark-submit is/akis_dogrula.py --etiket ana --gonderilen 6000
Çıktı: kanit/akis/<etiket>-dogrulama.txt
"""
import argparse, glob, json, os
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
ap.add_argument("--gonderilen", type=int, default=0, help="üreticinin 'toplam N olay' satırındaki N (birden çok çalıştırma: toplamı)")
ap.add_argument("--kit", default="/kit")
a = ap.parse_args()
K = f"s3a://tablolar/satis/akis/{a.etiket}"
spark = SparkSession.builder.appName(f"akis-dogrula-{a.etiket}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
satir = []
def p(x=""):
    print(x, flush=True); satir.append(str(x))

oz = spark.read.format("delta").load(f"{K}/yigin_ozet")
hr = spark.read.format("delta").load(f"{K}/stok_hareket")
r = oz.agg(F.count("*").alias("yigin"), F.countDistinct("batch_id").alias("farkli_yigin"),
           F.sum("tekil_olay").alias("tekil"), F.sum("gec_olay").alias("gec")).first()
h = hr.agg(F.sum("olay_sayisi").alias("olay"), F.sum("net").alias("net"),
           F.count("*").alias("satir"), F.countDistinct("batch_id").alias("yigin")).first()
p(f"Deney: {a.etiket}")
p(f"Özet tablosu: {r['yigin']} satır / {r['farkli_yigin']} farklı batch_id (eşitse aynı yığın iki kez yazılmamış)")
p(f"Sayıma giren tekil olay (A1): {r['tekil']}  · bunların 30 sn'den geç gelenleri: {r['gec']}")
p(f"Stok hareket tablosundaki olay toplamı: {h['olay']} · net stok hareketi: {h['net']} · {h['yigin']} yığın")

atilan, ilerleme = {}, sorted(glob.glob(os.path.join(a.kit, "kanit", "akis", f"{a.etiket}-ilerleme.jsonl")))
for f in ilerleme:
    for l in open(f, encoding="utf-8"):
        k = json.loads(l)
        for d in k["durum"]:
            key = (k["sorgu"], d["op"])
            atilan[key] = atilan.get(key, 0) + (d.get("numRowsDroppedByWatermark") or 0)
for (q, op), v in sorted(atilan.items()):
    p(f"Watermark'la atılan satır · {q} · {op}: {v}")
if a.gonderilen:
    p(f"Üreticinin gönderdiği (tekrarlar hariç): {a.gonderilen}")
    fark = a.gonderilen - (r['tekil'] or 0)
    p(f"Fark (gönderilen − sayılan): {fark}  → kirli kayıt filtresi + watermark'la atılan + henüz işlenmemiş")
p("Delta geçmişi (stok_hareket):")
for x in spark.sql(f"DESCRIBE HISTORY delta.`{K}/stok_hareket`").select("version", "timestamp", "operation").orderBy("version").collect()[-5:]:
    p(f"  v{x['version']} {x['timestamp']} {x['operation']}")
with open(os.path.join(a.kit, "kanit", "akis", f"{a.etiket}-dogrulama.txt"), "w", encoding="utf-8") as f:
    f.write("\n".join(satir) + "\n")
spark.stop()
