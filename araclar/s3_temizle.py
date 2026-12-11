# -*- coding: utf-8 -*-
"""S3'teki alanı önek bazında gösterir; --sil ile yalnızca GEÇİCİ deney çıktılarını siler.

  docker compose exec araclar python araclar/s3_temizle.py          # sadece listele
  docker compose exec araclar python araclar/s3_temizle.py --sil    # geçicileri sil

Silinmeyenler: ham veri (üretici zaten yeniden yazar), Silver/Gold/karantina, akış Delta tabloları ve checkpoint'ler.
"""
import sys
from collections import defaultdict
from ortak import s3, KOVALAR

GECICI = [("islenmis", "olcum/"),                 # olcum_toplu.py: 3 kodek kopyası (yeniden üretilir)
          ("islenmis", "deney_atomik_parquet/"),  # delta_deney.py: çıplak Parquet kopyası
          ("tablolar", "satis/deney_atomik/"),    # delta_deney.py: Delta kopyası
          ("islenmis", "_test/"),                 # eski izole doğrulama çalıştırmaları
          ("tablolar", "_test/")]

c = s3()
toplam = defaultdict(int)
for k in KOVALAR:
    for sayfa in c.get_paginator("list_objects_v2").paginate(Bucket=k):
        for o in sayfa.get("Contents", []):
            parca = o["Key"].split("/")
            toplam[f"{k}/{'/'.join(parca[:2]) if len(parca) > 2 else parca[0]}"] += o["Size"]
for yol, b in sorted(toplam.items(), key=lambda x: -x[1]):
    print(f"{b / 1e6:10.1f} MB  s3://{yol}")
print(f"{sum(toplam.values()) / 1e6:10.1f} MB  TOPLAM")

if "--sil" in sys.argv:
    for kova, onek in GECICI:
        anahtarlar = [o["Key"] for s in c.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek)
                      for o in s.get("Contents", [])]
        for i in range(0, len(anahtarlar), 1000):
            c.delete_objects(Bucket=kova, Delete={"Objects": [{"Key": x} for x in anahtarlar[i:i + 1000]]})
        print(f"silindi: s3://{kova}/{onek} ({len(anahtarlar)} nesne)")
