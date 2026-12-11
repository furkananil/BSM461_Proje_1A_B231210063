# -*- coding: utf-8 -*-
"""Z6/Z9 — servis deposu erişim desenleri ve gecikme ölçümü (araclar kapsayıcısında).

  docker compose exec araclar python araclar/servis_olcum.py --etiket ana
Çıktı: kanit/servis-olcum.txt (+ kanit/olcumler_toplu.csv'ye satırlar)
"""
import argparse, csv, statistics, time
from datetime import datetime, timezone
from elasticsearch import Elasticsearch
from pymongo import MongoClient, ASCENDING, DESCENDING
from ortak import ES_ADRES, MONGO_ADRES

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", default="ana")
ap.add_argument("--n", type=int, default=1000)
a = ap.parse_args()
db = MongoClient(MONGO_ADRES)["bsm461"]
es = Elasticsearch(ES_ADRES)
stok, ciro = db["satis-stok-anlik"], db["satis-ciro-saatlik"]
stok.create_index([("etiket", ASCENDING), ("kritik", ASCENDING)])
ciro.create_index([("etiket", ASCENDING), ("magaza_id", ASCENDING), ("pencere_baslangic", DESCENDING)])
cikti, olc = [], []
calisma = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def olc_et(ad, fn):
    fn()
    s = []
    for _ in range(a.n):
        t = time.perf_counter(); fn(); s.append((time.perf_counter() - t) * 1000)
    s.sort()
    q = lambda p: s[min(len(s) - 1, int(p * len(s)))]
    satir = f"{ad}: n={a.n} p50={q(.5):.2f} ms p95={q(.95):.2f} ms p99={q(.99):.2f} ms max={s[-1]:.2f} ms"
    print(satir, flush=True); cikti.append(satir)
    olc.append((ad, q(.99)))


E_ = a.etiket
olc_et("mongo_kritik_urunler", lambda: list(stok.find({"etiket": E_, "kritik": True}, {"_id": 0, "urun_id": 1, "anlik_stok": 1})))
olc_et("mongo_tek_urun_stok", lambda: stok.find_one({"_id": f"{E_}:17"}))
olc_et("mongo_magaza_son24_saat_ciro", lambda: list(ciro.find({"etiket": E_, "magaza_id": 3}).sort("pencere_baslangic", -1).limit(24)))
olc_et("es_magaza_ciro_toplami_agg", lambda: es.search(index="satis-ciro-saatlik", size=0,
       query={"term": {"etiket.keyword": E_}},
       aggs={"m": {"terms": {"field": "magaza_id", "size": 50}, "aggs": {"c": {"sum": {"field": "ciro"}}}}}))
olc_et("es_kritik_arama", lambda: es.search(index="satis-stok-anlik", size=50,
       query={"bool": {"filter": [{"term": {"etiket.keyword": E_}}, {"term": {"kritik": True}}]}}))
ornek = list(stok.find({"etiket": E_, "kritik": True}, {"_id": 0, "urun_id": 1, "anlik_stok": 1}).sort("anlik_stok", 1).limit(10))
cikti.append(f"Kritik ürün sayısı: {stok.count_documents({'etiket': E_, 'kritik': True})} · en düşük 10: {ornek}")
agg = es.search(index="satis-ciro-saatlik", size=0, query={"term": {"etiket.keyword": E_}},
                aggs={"m": {"terms": {"field": "magaza_id", "size": 5, "order": {"c": "desc"}}, "aggs": {"c": {"sum": {"field": "ciro"}}}}})
cikti.append("ES toplama — en yüksek cirolu 5 mağaza: " + str([(b["key"], round(b["c"]["value"], 2)) for b in agg["aggregations"]["m"]["buckets"]]))
cikti.append("Mongo explain (kritik sorgu): " + str(stok.find({"etiket": E_, "kritik": True}).explain()["queryPlanner"]["winningPlan"]))
print("\n".join(cikti[-3:]))
open("/kit/kanit/servis-olcum.txt", "w", encoding="utf-8").write("\n".join(cikti) + "\n")
with open("/kit/kanit/olcumler_toplu.csv", "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    for ad, p99 in olc:
        w.writerow([calisma, datetime.now(timezone.utc).isoformat(timespec="seconds"), "Z6", f"{ad}_p99", f"{p99:.2f}", "ms", a.n, "sıcak önbellek, tek makine"])
