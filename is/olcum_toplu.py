# -*- coding: utf-8 -*-
"""Toplu hat ölçümleri — Z2 (biçim/kodek), Z3 (sıcak nokta), Z4 (dosya düzeni),
Z5 (join stratejisi performans kararı), Z10 (kirli veri) ve iki toplu sorunun sonuçları.

Çalıştırma (deponun kökünde):
  docker compose exec spark spark-submit is/olcum_toplu.py
  docker compose exec spark spark-submit is/olcum_toplu.py --ui-bekle 180   # Spark UI ekran görüntüsü için

Çıktılar (kapsayıcıda /kit = deponun kökü):
  kanit/olcumler_toplu.csv          bütün ölçümler (uzun biçim: bilesen, olcum, deger, birim, tekrar, not)
  kanit/explain-1.txt                broadcast join planı (varsayılan)
  kanit/explain-2.txt                sort-merge join planı (broadcast kapalı)
  analiz/veri/*.csv                  toplu soruların sonuçları (grafikler analiz/grafikler.py ile)
"""
import argparse
import csv
import io
import os
import statistics
import sys
import time
from contextlib import redirect_stdout
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F, types as T

HAM = "s3a://ham/satis/"
SILVER = "s3a://tablolar/satis/silver"
URUNLER = "s3a://ham/boyut/satis/urunler.csv"
MAGAZALAR = "s3a://ham/boyut/satis/magazalar.csv"
OLCUM_KOK = "s3a://islenmis/olcum/satis"

SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.IntegerType()),
    T.StructField("urun_id", T.IntegerType()),
    T.StructField("adet", T.IntegerType()),
    T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType()),
    T.StructField("_corrupt_record", T.StringType()),
])

ap = argparse.ArgumentParser()
ap.add_argument("--kit", default="/kit", help="deponun kapsayıcıdaki kökü")
ap.add_argument("--ham", default=HAM)
ap.add_argument("--silver", default=SILVER)
ap.add_argument("--urunler", default=URUNLER)
ap.add_argument("--magazalar", default=MAGAZALAR)
ap.add_argument("--olcum-kok", default=OLCUM_KOK)
ap.add_argument("--tekrar", type=int, default=3, help="her süre ölçümünün tekrar sayısı")
ap.add_argument("--ui-bekle", type=int, default=0, help="sonda N sn bekle (Spark UI ekran görüntüsü için)")
ap.add_argument("--atla", default="", help="virgüllü: bicim,sicak,join,sorular,kirli")
a = ap.parse_args()
atla = set(x for x in a.atla.split(",") if x)

KANIT = os.path.join(a.kit, "kanit")
VERI = os.path.join(a.kit, "analiz", "veri")
os.makedirs(KANIT, exist_ok=True)
os.makedirs(VERI, exist_ok=True)
OLCUM_DOSYA = os.path.join(KANIT, "olcumler_toplu.csv")
CALISMA = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

spark = (SparkSession.builder.appName("olcum-toplu-satis")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
jvm = spark._jvm
hconf = spark._jsc.hadoopConfiguration()

yeni = not os.path.exists(OLCUM_DOSYA)
olcum_f = open(OLCUM_DOSYA, "a", newline="", encoding="utf-8")
olcum_w = csv.writer(olcum_f)
if yeni:
    olcum_w.writerow(["calisma", "zaman_utc", "bilesen", "olcum", "deger", "birim", "tekrar", "not"])


def yaz(bilesen, olcum, deger, birim="", tekrar="", not_=""):
    olcum_w.writerow([CALISMA, datetime.now(timezone.utc).isoformat(timespec="seconds"),
                      bilesen, olcum, deger, birim, tekrar, not_])
    olcum_f.flush()
    print(f"[{bilesen}] {olcum} = {deger} {birim} {('(n=' + str(tekrar) + ')') if tekrar else ''} {not_}", flush=True)


def ozet(bilesen, olcum, sureler, not_=""):
    ort = statistics.mean(sureler)
    sd = statistics.pstdev(sureler) if len(sureler) > 1 else 0.0
    yaz(bilesen, olcum + "_ort", f"{ort:.3f}", "s", len(sureler),
        f"tekil={';'.join(f'{s:.3f}' for s in sureler)} std={sd:.3f} {not_}".strip())
    return ort


def zamanla(fn, n=None):
    n = n or a.tekrar
    sureler = []
    for _ in range(n):
        t = time.perf_counter()
        fn()
        sureler.append(time.perf_counter() - t)
    return sureler


def yol_ozeti(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    toplam, adet, veri_adet, veri_bayt = 0, 0, 0, 0
    it = fs.listFiles(p, True)
    while it.hasNext():
        st = it.next()
        ad = st.getPath().toString()
        toplam += st.getLen()
        adet += 1
        if ad.endswith(".parquet") or ad.endswith(".jsonl") or ad.endswith(".json"):
            if "_delta_log" not in ad:
                veri_adet += 1
                veri_bayt += st.getLen()
    return {"bayt": toplam, "dosya": adet, "veri_dosya": veri_adet, "veri_bayt": veri_bayt}


def explain_metni(df):
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue()


def csv_yaz(ad, satirlar, basliklar):
    with open(os.path.join(VERI, ad), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(basliklar)
        for r in satirlar:
            w.writerow([r[b] for b in basliklar])
    print(f"→ analiz/veri/{ad} ({len(satirlar)} satır)", flush=True)


t_basla = time.time()
ham = (spark.read.schema(SEMA).option("mode", "PERMISSIVE")
       .option("columnNameOfCorruptRecord", "_corrupt_record").json(a.ham))

# ── Z10: kirli veri sayımı ───────────────────────────────────────────────
if "kirli" not in atla:
    h = ham.withColumn("ts", F.to_timestamp("olay_zamani")).cache()
    toplam = h.count()
    yaz("Z10", "ham_satir", toplam, "satır")
    kurallar = {
        "bozuk_json": F.col("_corrupt_record").isNotNull(),
        "olay_zamani_eksik": F.col("ts").isNull(),
        "siparis_id_eksik": F.col("siparis_id").isNull() | (F.trim("siparis_id") == ""),
        "magaza_id_eksik": F.col("magaza_id").isNull(),
        "urun_id_eksik": F.col("urun_id").isNull(),
        "adet_eksik_veya_gecersiz": F.col("adet").isNull() | (F.col("adet") <= 0),
        "birim_fiyat_eksik_veya_gecersiz": F.col("birim_fiyat").isNull() | (F.col("birim_fiyat") < 0),
        "tur_eksik_veya_gecersiz": F.col("tur").isNull() | ~F.col("tur").isin("satis", "iade", "stok_girisi"),
    }
    r = h.agg(*[F.sum(F.when(k, 1).otherwise(0)).alias(ad) for ad, k in kurallar.items()],
              F.sum(F.when(F.greatest(*[k.cast("int") for k in kurallar.values()]) == 1, 1)
                    .otherwise(0)).alias("en_az_bir_kusur")).first().asDict()
    for ad, d in r.items():
        yaz("Z10", f"kirli_{ad}", int(d or 0), "satır", "", "kurallar örtüşebilir; toplam değil")
    anahtar = ["siparis_id", "olay_zamani", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
    tekrar = toplam - h.dropDuplicates(anahtar).count()
    yaz("Z3/Z10", "birebir_tekrar_eden_satir", tekrar, "satır", "", "tüm alanları aynı olan fazladan kopya")
    sid_tekrar = toplam - h.select("siparis_id").distinct().count()
    yaz("Z3", "siparis_id_tekrar_fazlasi", sid_tekrar, "satır", "", "null siparis_id'ler tek değer sayılır")
    # Tekrarın etkisi: tekilleştirmeden satış adedi ne kadar şişerdi?
    sat = h.filter("tur = 'satis'")
    ham_adet = sat.agg(F.sum("adet")).first()[0]
    tekil_adet = sat.dropDuplicates(anahtar).agg(F.sum("adet")).first()[0]
    yaz("Z3", "idempotentlik_satis_adedi_tekilsiz", ham_adet, "adet")
    yaz("Z3", "idempotentlik_satis_adedi_tekil", tekil_adet, "adet", "", f"fark={ham_adet - tekil_adet} adet stoktan fazladan düşerdi")
    h.unpersist()

# ── Z2 + Z4: JSON ↔ Parquet, üç kodek ─────────────────────────────────────
if "bicim" not in atla:
    js = yol_ozeti(a.ham)
    yaz("Z2", "json_boyut", js["veri_bayt"], "bayt", "", f"{js['veri_dosya']} dosya")
    yaz("Z4", "ham_json_dosya_sayisi", js["veri_dosya"], "dosya", "", f"ort {js['veri_bayt'] / max(js['veri_dosya'], 1) / 1e6:.1f} MB")

    def sorgu(df):
        # Aynı sorgu iki biçimde: mağaza başına satış cirosu (iki sütun + filtre)
        (df.filter(F.col("tur") == "satis")
           .groupBy("magaza_id").agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro"))
           .write.format("noop").mode("overwrite").save())

    json_df = spark.read.schema(SEMA).json(a.ham)
    ozet("Z2", "sorgu_json", zamanla(lambda: sorgu(json_df)))

    temiz = (spark.read.schema(SEMA).json(a.ham).drop("_corrupt_record")
             .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
             .withColumn("tarih", F.to_date("olay_zamani")))
    for kodek in ["snappy", "zstd", "gzip"]:
        yol = f"{a.olcum_kok}/parquet_{kodek}"
        t = time.perf_counter()
        (temiz.write.mode("overwrite").option("compression", kodek)
         .partitionBy("tarih").parquet(yol))
        yaz_s = time.perf_counter() - t
        oz = yol_ozeti(yol)
        yaz("Z2", f"parquet_{kodek}_boyut", oz["veri_bayt"], "bayt", "",
            f"{oz['veri_dosya']} dosya; JSON/Parquet oranı={js['veri_bayt'] / max(oz['veri_bayt'], 1):.2f}x")
        yaz("Z2", f"parquet_{kodek}_yazma", f"{yaz_s:.3f}", "s", 1)
        pq = spark.read.parquet(yol)
        ozet("Z2", f"sorgu_parquet_{kodek}", zamanla(lambda: sorgu(pq)))

    # Pushdown kanıtı (Z2): filtreli sorgunun planı
    pq = spark.read.parquet(f"{a.olcum_kok}/parquet_snappy")
    with open(os.path.join(KANIT, "explain-pushdown.txt"), "w", encoding="utf-8") as f:
        f.write(explain_metni(pq.filter(F.col("tur") == "satis").groupBy("magaza_id")
                              .agg(F.sum(F.col("adet") * F.col("birim_fiyat")))))

    # Z4: Silver Delta dosya düzeni
    sv = yol_ozeti(a.silver)
    yaz("Z4", "silver_parquet_dosya", sv["veri_dosya"], "dosya", "",
        f"ort {sv['veri_bayt'] / max(sv['veri_dosya'], 1) / 1e6:.2f} MB; toplam {sv['veri_bayt'] / 1e6:.1f} MB")
    t = time.perf_counter()
    p = jvm.org.apache.hadoop.fs.Path(a.silver)
    fs = p.getFileSystem(hconf)
    it = fs.listFiles(p, True)
    n = 0
    while it.hasNext():
        it.next(); n += 1
    yaz("Z4", "silver_ozyinelemeli_listeleme", f"{time.perf_counter() - t:.3f}", "s", 1, f"{n} nesne")

# ── Z3: bölüm anahtarı adayları, sıcak nokta ──────────────────────────────
if "sicak" not in atla:
    s = spark.read.format("delta").load(a.silver).cache()
    n = s.count()
    for aday in ["urun_id", "magaza_id", "tarih", "siparis_id"]:
        en_buyuk = s.groupBy(aday).count().agg(F.max("count")).first()[0]
        dag = (s.withColumn("_b", F.pmod(F.hash(F.col(aday)), F.lit(8)))
                .groupBy("_b").count().agg(F.max("count").alias("mx"), F.avg("count").alias("ort")).first())
        yaz("Z3", f"aday_{aday}_en_buyuk_anahtar_payi", f"{100 * en_buyuk / n:.3f}", "%")
        yaz("Z3", f"aday_{aday}_8bolum_max_bolu_ort", f"{dag['mx'] / dag['ort']:.3f}", "oran")
    # Tuzlama: urun_id + 0..3 tuz
    dag = (s.withColumn("_tuz", (F.rand(42) * 4).cast("int"))
            .withColumn("_b", F.pmod(F.hash("urun_id", "_tuz"), F.lit(8)))
            .groupBy("_b").count().agg(F.max("count").alias("mx"), F.avg("count").alias("ort")).first())
    yaz("Z3", "urun_id_tuzlu4_8bolum_max_bolu_ort", f"{dag['mx'] / dag['ort']:.3f}", "oran")
    ilk10 = s.groupBy("urun_id").count().orderBy(F.desc("count")).limit(10).collect()
    csv_yaz("urun_yogunluk_ilk10.csv", [r.asDict() for r in ilk10], ["urun_id", "count"])
    s.unpersist()

# ── Z5: join stratejisi — broadcast ↔ sort-merge, ölçümlü ─────────────────
urunler = spark.read.option("header", True).schema(
    "urun_id INT, kategori STRING, marka STRING, birim_maliyet DOUBLE").csv(a.urunler)
magazalar = spark.read.option("header", True).schema(
    "magaza_id INT, sehir STRING, metrekare INT").csv(a.magazalar)


def zenginlestir():
    s = spark.read.format("delta").load(a.silver)
    return (s.join(urunler, "urun_id", "left").join(magazalar, "magaza_id", "left"))


def toplu_sorgu():
    z = zenginlestir()
    return (z.groupBy("kategori", "sehir")
             .agg(F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))).alias("ciro"),
                  F.sum(F.when(F.col("tur") == "satis", F.col("adet"))).alias("satis_adedi"),
                  F.sum(F.when(F.col("tur") == "iade", F.col("adet"))).alias("iade_adedi"))
             .orderBy(F.desc("ciro")))


if "join" not in atla:
    esik_once = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    # 1) Varsayılan: küçük boyut tabloları otomatik broadcast edilir
    with open(os.path.join(KANIT, "explain-1.txt"), "w", encoding="utf-8") as f:
        f.write("# Broadcast hash join (varsayılan, autoBroadcastJoinThreshold=" + esik_once + ")\n")
        f.write(explain_metni(toplu_sorgu()))
    toplu_sorgu().write.format("noop").mode("overwrite").save()   # ısınma
    bhj = ozet("Z5", "join_broadcast", zamanla(lambda: toplu_sorgu().write.format("noop").mode("overwrite").save()))
    # 2) Broadcast kapalı → sort-merge join (her join için iki taraf da shuffle)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    with open(os.path.join(KANIT, "explain-2.txt"), "w", encoding="utf-8") as f:
        f.write("# Sort-merge join (autoBroadcastJoinThreshold=-1)\n")
        f.write(explain_metni(toplu_sorgu()))
    smj = ozet("Z5", "join_sortmerge", zamanla(lambda: toplu_sorgu().write.format("noop").mode("overwrite").save()))
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik_once)
    yaz("Z5", "join_hizlanma", f"{smj / bhj:.2f}", "x", "", "sortmerge_ort / broadcast_ort")
    # 3) Shuffle bölüm sayısı: 8 (kit) ↔ 200 (Spark varsayılanı)
    for b in ["200", "8"]:
        spark.conf.set("spark.sql.shuffle.partitions", b)
        ozet("Z5", f"shuffle_partitions_{b}", zamanla(lambda: toplu_sorgu().write.format("noop").mode("overwrite").save()))
    spark.conf.set("spark.sql.shuffle.partitions", "8")

# ── Toplu sorular: sonuçlar CSV'ye (grafikler analiz/grafikler.py) ───────
if "sorular" not in atla:
    z = zenginlestir().withColumn("tr_zaman", F.from_utc_timestamp("olay_zamani", "Europe/Istanbul"))
    satis = F.col("tur") == "satis"
    # Soru T1: kategori bazında satış, iade, iade oranı, ciro ve brüt kâr
    t1 = (z.groupBy("kategori").agg(
            F.sum(F.when(satis, F.col("adet")).otherwise(0)).alias("satis_adedi"),
            F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"),
            F.round(F.sum(F.when(satis, F.col("adet") * F.col("birim_fiyat")).otherwise(0)), 2).alias("ciro"),
            F.round(F.sum(F.when(satis, F.col("adet") * (F.col("birim_fiyat") - F.col("birim_maliyet"))).otherwise(0)), 2).alias("brut_kar"))
          .withColumn("iade_orani_yuzde", F.round(100 * F.col("iade_adedi") / F.col("satis_adedi"), 3))
          .orderBy(F.desc("ciro")).collect())
    csv_yaz("t1_kategori.csv", [r.asDict() for r in t1],
            ["kategori", "satis_adedi", "iade_adedi", "iade_orani_yuzde", "ciro", "brut_kar"])
    t1u = (z.groupBy("urun_id", "kategori").agg(
            F.sum(F.when(satis, F.col("adet")).otherwise(0)).alias("satis_adedi"),
            F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"))
           .orderBy(F.desc("satis_adedi")).limit(15).collect())
    csv_yaz("t1_en_cok_satan_urun.csv", [r.asDict() for r in t1u], ["urun_id", "kategori", "satis_adedi", "iade_adedi"])
    # Soru T2: mağaza karşılaştırması — ciro, m² başına ciro
    t2 = (z.filter(satis).groupBy("magaza_id", "sehir", "metrekare").agg(
            F.round(F.sum(F.col("adet") * F.col("birim_fiyat")), 2).alias("ciro"),
            F.count("*").alias("satis_olayi"))
          .withColumn("m2_basina_ciro", F.round(F.col("ciro") / F.col("metrekare"), 2))
          .orderBy(F.desc("ciro")).collect())
    csv_yaz("t2_magaza.csv", [r.asDict() for r in t2],
            ["magaza_id", "sehir", "metrekare", "ciro", "satis_olayi", "m2_basina_ciro"])
    # Destek: TR saatine ve haftanın gününe göre ciro deseni
    t2s = (z.filter(satis).groupBy(F.dayofweek("tr_zaman").alias("haftanin_gunu"), F.hour("tr_zaman").alias("saat"))
           .agg(F.round(F.sum(F.col("adet") * F.col("birim_fiyat")), 2).alias("ciro"),
                F.count("*").alias("satis_olayi"))
           .orderBy("haftanin_gunu", "saat").collect())
    csv_yaz("t2_saat_gun_deseni.csv", [r.asDict() for r in t2s], ["haftanin_gunu", "saat", "ciro", "satis_olayi"])
    t2g = (z.filter(satis).groupBy(F.to_date("tr_zaman").alias("gun"), "magaza_id")
           .agg(F.round(F.sum(F.col("adet") * F.col("birim_fiyat")), 2).alias("ciro"))
           .orderBy("gun", "magaza_id").collect())
    csv_yaz("t2_gunluk_magaza_ciro.csv", [dict(r.asDict(), gun=str(r["gun"])) for r in t2g], ["gun", "magaza_id", "ciro"])

yaz("genel", "olcum_toplu_toplam_sure", f"{time.time() - t_basla:.1f}", "s", 1,
    f"spark.sql.shuffle.partitions=8; driver 1g; veri={a.ham}")
olcum_f.close()
print("✓ ölçümler bitti → kanit/olcumler_toplu.csv", flush=True)

if a.ui_bekle:
    print(f"Spark UI açık: http://localhost:4040 — {a.ui_bekle} sn sonra kapanacak. "
          "Jobs, Stages ve bir aşamanın 'Summary Metrics' (görev süresi dağılımı) ekranını kaydedin.", flush=True)
    time.sleep(a.ui_bekle)
spark.stop()
