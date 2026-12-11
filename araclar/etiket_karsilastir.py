# -*- coding: utf-8 -*-
"""İki (ya da daha çok) akış çalıştırmasının sonuçlarını ES'ten yan yana koyar (tekrarlanabilirlik kanıtı).

  docker compose exec araclar python araclar/etiket_karsilastir.py ana ana-tekrar
Çıktı ekrana ve kanit/akis/tekrarlanabilirlik.txt dosyasına yazılır.
"""
import sys
from elasticsearch import Elasticsearch
from ortak import ES_ADRES

es = Elasticsearch(ES_ADRES)
etiketler = sys.argv[1:] or ["ana", "ana-tekrar"]
satirlar, stoklar = [], {}
for e in etiketler:
    q = {"term": {"etiket.keyword": e}}
    c = es.search(index="satis-ciro-saatlik", size=0, query=q,
                  aggs={"c": {"sum": {"field": "ciro"}}, "n": {"sum": {"field": "olay_sayisi"}}})["aggregations"]
    s = es.search(index="satis-stok-anlik", size=0, query=q,
                  aggs={"k": {"filter": {"term": {"kritik": True}}}, "m": {"min": {"field": "anlik_stok"}},
                        "t": {"sum": {"field": "net_hareket"}}})["aggregations"]
    hepsi = es.search(index="satis-stok-anlik", size=500, query=q, _source=["urun_id", "anlik_stok"])["hits"]["hits"]
    stoklar[e] = {h["_source"]["urun_id"]: h["_source"]["anlik_stok"] for h in hepsi}
    satirlar.append(f"{e:12s} olay={int(c['n']['value']):>7,} ciro={c['c']['value']:>16,.2f} TL  "
                    f"kritik={s['k']['doc_count']:>3}  en_dusuk_stok={int(s['m']['value'] or 0):>5}  "
                    f"net_hareket={int(s['t']['value']):>8,}  urun={len(stoklar[e])}")
if len(etiketler) >= 2:
    a, b = etiketler[0], etiketler[1]
    ortak = set(stoklar[a]) & set(stoklar[b])
    farkli = [u for u in sorted(ortak) if stoklar[a][u] != stoklar[b][u]]
    satirlar.append(f"500 ürünün anlık stoku: {len(ortak) - len(farkli)} aynı, {len(farkli)} farklı"
                    + (f" (ilk farklar: {[(u, stoklar[a][u], stoklar[b][u]) for u in farkli[:5]]})" if farkli else ""))
metin = "\n".join(satirlar)
print(metin)
open("/kit/kanit/akis/tekrarlanabilirlik.txt", "w", encoding="utf-8").write(metin + "\n")
