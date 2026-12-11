# -*- coding: utf-8 -*-
"""Z9 — Kibana panosunu kurar (araclar kapsayıcısında):
  1) analiz/veri/*.csv (toplu hat sonuçları) -> ES 'satis-gecmis-*' indeksleri (silinip yeniden yazılır)
  2) analiz/pano/satis_pano.ndjson -> Kibana saved objects (_import, overwrite)

  docker compose --profile servis --profile pano up -d
  docker compose exec araclar python araclar/pano_kur.py
  Pano: http://localhost:5601/app/dashboards#/view/satis-pano
"""
import csv, json, os, time, uuid
from urllib.request import Request, urlopen
from elasticsearch import Elasticsearch, helpers
from ortak import ES_ADRES

KIT = "/kit"
KIBANA = os.environ.get("KIBANA_ADRES", "http://kibana:5601")
V = os.path.join(KIT, "analiz", "veri")
es = Elasticsearch(ES_ADRES)

GUN_AD = {1: "Paz", 2: "Pzt", 3: "Sal", 4: "Çar", 5: "Per", 6: "Cum", 7: "Cmt"}
GUN_SIRA = {2: 1, 3: 2, 4: 3, 5: 4, 6: 5, 7: 6, 1: 7}


def oku(ad):
    with open(os.path.join(V, ad), encoding="utf-8") as f:
        return list(csv.DictReader(f))


def yukle(indeks, mapping, belgeler):
    es.options(ignore_status=[404]).indices.delete(index=indeks)
    es.indices.create(index=indeks, mappings={"properties": mapping})
    helpers.bulk(es, ({"_index": indeks, "_source": b} for b in belgeler), refresh=True)
    print(f"  {indeks}: {es.count(index=indeks)['count']} belge", flush=True)


print("1) Geçmiş veriler ES'e yükleniyor")
yukle("satis-gecmis-gunluk", {"gun": {"type": "date"}, "magaza_id": {"type": "integer"}, "ciro": {"type": "double"}},
      [{"gun": r["gun"], "magaza_id": int(r["magaza_id"]), "ciro": float(r["ciro"])} for r in oku("t2_gunluk_magaza_ciro.csv")])
yukle("satis-gecmis-saat", {"gun_adi": {"type": "keyword"}, "gun_sira": {"type": "integer"}, "saat": {"type": "integer"}, "ciro": {"type": "double"}, "satis_olayi": {"type": "long"}},
      [{"gun_adi": GUN_AD[int(r["haftanin_gunu"])], "gun_sira": GUN_SIRA[int(r["haftanin_gunu"])], "saat": int(r["saat"]),
        "ciro": float(r["ciro"]), "satis_olayi": int(r["satis_olayi"])} for r in oku("t2_saat_gun_deseni.csv")])
yukle("satis-gecmis-kategori", {"kategori": {"type": "keyword"}, "satis_adedi": {"type": "long"}, "iade_adedi": {"type": "long"},
                                "iade_orani_yuzde": {"type": "double"}, "ciro": {"type": "double"}, "brut_kar": {"type": "double"}},
      [{"kategori": r["kategori"], "satis_adedi": int(r["satis_adedi"]), "iade_adedi": int(r["iade_adedi"]), "iade_orani_yuzde": float(r["iade_orani_yuzde"]),
        "ciro": float(r["ciro"]), "brut_kar": float(r["brut_kar"])} for r in oku("t1_kategori.csv")])
yukle("satis-gecmis-magaza", {"magaza_id": {"type": "integer"}, "sehir": {"type": "keyword"}, "metrekare": {"type": "integer"},
                              "ciro": {"type": "double"}, "satis_olayi": {"type": "long"}, "m2_basina_ciro": {"type": "double"}},
      [{"magaza_id": int(r["magaza_id"]), "sehir": r["sehir"], "metrekare": int(r["metrekare"]), "ciro": float(r["ciro"]),
        "satis_olayi": int(r["satis_olayi"]), "m2_basina_ciro": float(r["m2_basina_ciro"])} for r in oku("t2_magaza.csv")])

print("   Canlı indeksler (akış hattı yazar):")
for ind in ("satis-stok-anlik", "satis-ciro-saatlik"):
    try:
        n = es.count(index=ind, query={"term": {"etiket.keyword": "ana"}})["count"]
        print(f"  {ind}: etiket=ana {n} belge" + ("  <-- BOŞ: önce 'deneyler.ps1 -Adim servis' çalışmalı" if n == 0 else ""))
    except Exception as e:
        print(f"  {ind}: YOK ({type(e).__name__}) — önce 'deneyler.ps1 -Adim servis'")

print("2) Kibana'ya pano aktarılıyor")
for i in range(60):
    try:
        with urlopen(f"{KIBANA}/api/status", timeout=5) as r:
            if json.loads(r.read()).get("status", {}).get("overall", {}).get("level") == "available":
                break
    except Exception:
        pass
    time.sleep(5)
else:
    raise SystemExit("Kibana hazır değil: docker compose --profile pano up -d")

dosya = open(os.path.join(KIT, "analiz", "pano", "satis_pano.ndjson"), "rb").read()
sinir = uuid.uuid4().hex
govde = (f"--{sinir}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"satis_pano.ndjson\"\r\n"
         f"Content-Type: application/ndjson\r\n\r\n").encode() + dosya + f"\r\n--{sinir}--\r\n".encode()
req = Request(f"{KIBANA}/api/saved_objects/_import?overwrite=true", data=govde, method="POST",
              headers={"kbn-xsrf": "true", "Content-Type": f"multipart/form-data; boundary={sinir}"})
with urlopen(req, timeout=60) as r:
    sonuc = json.loads(r.read())
print(f"  başarılı: {sonuc.get('success')} · nesne: {sonuc.get('successCount')}")
for h in sonuc.get("errors", []):
    print("  HATA:", h.get("id"), h.get("error"))
print("Pano: http://localhost:5601/app/dashboards#/view/satis-pano")
