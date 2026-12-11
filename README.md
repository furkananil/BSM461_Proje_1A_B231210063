# BSM 461 Dönem Projesi — Şablon 2: Gerçek Zamanlı Satış ve Stok Takibi

Bir mağaza zincirinin satış, iade ve stok girişi olaylarını Kafka'dan alıp Spark Structured Streaming ile
10 saniyelik yığınlarla işleyen; kritik stoku ve mağaza başına saatlik ciroyu MongoDB, Elasticsearch ve Kibana'ya
taşıyan; geçmiş veriyi S3 üzerinde Delta tablolarıyla analiz eden uçtan uca hat.

<hr>
<img width="1863" height="921" alt="pano" src="https://github.com/user-attachments/assets/95e85738-1ef5-4625-a081-dfabb8fc0e35" />
<img width="1878" height="411" alt="pano-2" src="https://github.com/user-attachments/assets/cb90cb18-8d46-4292-8c05-8431d60aaae9" />
<img width="1878" height="427" alt="pano-3" src="https://github.com/user-attachments/assets/6d947fbc-169f-4949-89da-9a5bcf752e63" />
<hr>

| Soru | Tür | Kod |
|---|---|---|
| A1 — Hangi ürünün stoku kritik eşiğin (20) altına düştü? | Akış | `is/akis_satis.py` |
| A2 — Mağaza başına saatlik ciro ne? | Akış | `is/akis_satis.py` |
| T1 — Hangi kategoriler/ürünler en çok satıyor ve iade ediliyor? | Toplu | `is/toplu_is.py`, `is/olcum_toplu.py` |
| T2 — Mağazalar ciro ve m² verimi açısından nasıl karşılaştırılıyor; ciro hangi gün/saatte yoğun? | Toplu | `is/toplu_is.py`, `is/olcum_toplu.py` |

Senaryo kartı (`kanit/senaryo.txt`): ortalama 40 olay/s, tepe ×8, uyarı ≤ 30 sn, %5 olay ≤ 30 dk geç,
hiçbir olay kaybolmamalı, ham veri 30 gün, servis sorgusu p99 ≤ 2000 ms.

## Sıfırdan çalıştırma

Gereksinimler: Docker Desktop (WSL 2), Docker'a en az **7 GB** bellek (ES + Kibana + MongoDB açıkken), ~20 GB boş disk.
Komutlar deponun kökünde, Windows PowerShell'de çalıştırılır. Linux/macOS karşılıkları aşağıdaki tabloda.

```powershell
# 0) Altyapı: çekirdek + servis deposu + arama/pano
docker compose --profile servis --profile pano up -d
docker compose exec araclar python araclar/dogrula.py          # 5 yeşil tik
docker compose exec spark spark-submit is/dogrula_spark.py      # 3 yeşil tik

# 1) Toplu veri: 14 gün, 3.000.000 olay -> s3://ham/satis/
docker compose exec araclar python araclar/uretici.py --grup B231210063 --sablon satis --toplu 3000000 --gun 14

# 2) Deneyler (her adımın çıktısı kanit/ altına yazılır)
powershell -ExecutionPolicy Bypass -File .\deneyler.ps1 -Adim toplu     # ~1 dk  Silver/Gold/karantina
powershell -ExecutionPolicy Bypass -File .\deneyler.ps1 -Adim olcum     # ~2 dk  Z2/Z3/Z4/Z5/Z10 + toplu soru sonuçları
powershell -ExecutionPolicy Bypass -File .\deneyler.ps1 -Adim delta     # ~3 dk  Z7 sürümler + yarıda kesme
powershell -ExecutionPolicy Bypass -File .\deneyler.ps1 -Adim akis      # ~25 dk Z8 watermark + yeniden başlatma
powershell -ExecutionPolicy Bypass -File .\deneyler.ps1 -Adim servis    # ~8 dk  Z6 ana akış + servis gecikmesi
powershell -ExecutionPolicy Bypass -File .\deneyler.ps1 -Adim kirilma   # ~12 dk Z11 Kafka durdurma + tepe yük

# 3) Grafikler ve pano
docker compose exec araclar bash -c "pip install -q matplotlib && python analiz/grafikler.py"
docker compose exec araclar python araclar/pano_kur.py
#    -> http://localhost:5601/app/dashboards#/view/satis-pano
```

`akis` adımı `satislar` konusunu 3 bölümle yeniden oluşturur. Aynı anda tek Spark işi çalıştırın (her biri ~1–1,3 GB).

**Linux/macOS (bash) karşılıkları** — `deneyler.ps1` her adımda şunları çağırır:

| Adım | Komut |
|---|---|
| toplu | `docker compose exec spark spark-submit is/toplu_is.py --input toplu` |
| olcum | `docker compose exec spark spark-submit is/olcum_toplu.py --ui-bekle 150` (son 150 sn Spark UI: http://localhost:4040) |
| delta | `spark-submit is/delta_deney.py --mod hazirla`, ardından `--mod yaz-delta` ve `--mod yaz-parquet` (çalışırken `docker compose exec spark pkill -9 -f delta_deney.py`), sonra `--mod incele` |
| akis | Gateway: `docker compose exec -d araclar python araclar/servis_sink_gateway.py` · iş: `spark-submit is/akis_satis.py --etiket wm35-kart --watermark '35 minutes' --sure-sn 210` · üretici: `python araclar/uretici.py --grup B231210063 --sablon satis --hiz 50 --sure 120 [--gec-orani 0.3]` · mutabakat: `spark-submit is/akis_dogrula.py --etiket wm35-kart --gonderilen 6000` |
| servis | `spark-submit is/akis_satis.py --etiket ana --sure-sn 420` + üretici `--hiz 50 --sure 360` · `docker compose exec araclar python araclar/servis_olcum.py --etiket ana` |
| kirilma | akış + üretici çalışırken `docker compose stop kafka`, 60 sn sonra `docker compose start kafka`; tepe yük: üretici `--hiz 320 --sure 120` |

**Canlı pano gösterimi:** `PANO_ETIKET=canli` ile pano yeniden üretilir
(`docker compose exec -e PANO_ETIKET=canli araclar bash -c "python analiz/pano/pano_olustur.py && python araclar/pano_kur.py"`),
`spark-submit is/akis_satis.py --etiket canli` ve üretici `--hiz 40` çalıştırılır, Kibana'da otomatik yenileme 10 sn yapılır.

## Depo düzeni

| Yol | İçerik |
|---|---|
| `is/toplu_is.py` | Toplu hat: okuma → doğrulama/karantina → tekilleştirme → Silver → boyut join → Gold (Delta) |
| `is/olcum_toplu.py` | Ölçümler: JSON↔Parquet ve 3 kodek, sıcak nokta ve tuzlama, broadcast↔sort-merge, shuffle bölümü, kirli veri; T1/T2 sonuçları |
| `is/akis_satis.py` | Akış hattı: A1 kritik stok (Delta `txnVersion` ile idempotent) + A2 saatlik ciro (1 sa pencere, 35 dk watermark, update) |
| `is/akis_dogrula.py` | Akış mutabakatı: gönderilen ↔ sayılan ↔ watermark'la atılan, yığın tekilliği |
| `is/delta_deney.py` | Z7: iki sürüm, zaman yolculuğu, yarıda kesilen yazma (Delta ↔ çıplak Parquet) |
| `araclar/servis_sink_gateway.py` | Akış işinden MongoDB/ES'e idempotent upsert (sabit `_id`) |
| `araclar/servis_olcum.py` | Z6: servis deposu erişim desenleri, p50/p95/p99 |
| `araclar/pano_kur.py`, `analiz/pano/` | Z9: Kibana panosu (12 Vega-Lite paneli) ve kurulumu |
| `analiz/grafikler.py`, `analiz/veri/`, `analiz/grafikler/` | Z10: toplu soru sonuçları ve grafikler |
| `deneyler.ps1` | Bütün deneylerin otomasyonu |
| `kanit/` | Ham çıktılar: `olcumler_toplu.csv`, `olcumler.csv`, `explain-*.txt`, `spark-ui-*.png`, `pano*.png`, `ortam.png`, `akis/`, `batch/`, `kirilma-deneyi/` |

## Kanıt dizini (bileşen → dosya)

| Bileşen | Kanıt |
|---|---|
| Z1 ölçek | `kanit/olcumler_toplu.csv` (`json_boyut`, `parquet_zstd_boyut`) |
| Z2 biçim/kodek, pushdown | `kanit/olcumler_toplu.csv` (Z2 satırları), `kanit/explain-pushdown.txt` |
| Z3 sıcak nokta, idempotentlik | `kanit/olcumler_toplu.csv` (Z3), `analiz/veri/urun_yogunluk_ilk10.csv` |
| Z4 dosya düzeni | `kanit/olcumler_toplu.csv` (Z4) |
| Z5 toplu hat ve performans kararı | `kanit/batch/toplu-*.log`, `kanit/explain-1.txt`, `kanit/explain-2.txt`, `kanit/spark-ui-*.png` |
| Z6 servis deposu | `kanit/servis-olcum.txt` |
| Z7 Delta | `kanit/batch/delta-*.log` |
| Z8 akış | `kanit/akis/*-dogrulama.txt`, `*-ilerleme.jsonl`, `*-yigin.jsonl`, `konu-tanimi.txt` |
| Z9 pano | `kanit/pano.png`, `kanit/pano-2.png`, `kanit/pano-3.png` |
| Z10 veri kalitesi ve grafikler | `kanit/olcumler_toplu.csv` (Z10), `analiz/grafikler/*.png` |
| Z11 kırılma | `kanit/kirilma-deneyi/`, `kanit/akis/k-*`, `kanit/akis/yeniden-*` |

## Altyapı

| Bileşen | Sürüm | Adres |
|---|---|---|
| Kafka (KRaft, tek düğüm) | 4.0.0 | `localhost:9092` (kapsayıcı içinden `kafka:29092`) |
| S3 (SeaweedFS) | 4.48 | `localhost:8333` · kovalar: `ham`, `islenmis`, `tablolar` |
| Spark + Delta Lake | 3.5.3 + 3.2.1 | Spark UI `http://localhost:4040` (iş çalışırken) |
| MongoDB | 7.0 | `localhost:27017` · veritabanı `bsm461` |
| Elasticsearch | 8.15.3 | `http://localhost:9200` |
| Kibana | 8.15.3 | `http://localhost:5601` |

Bellek: her `spark-submit` ~1–1,3 GB'lık ayrı bir süreç açar; aynı anda tek Spark işi çalıştırın.
Kibana kullanılmıyorsa `docker compose stop kibana` ~1 GB kazandırır.

## Durdurmak ve temizlemek

```powershell
docker compose stop                                                       # durdur; "docker compose start" ile devam
docker compose --profile arama --profile pano --profile servis down       # kapsayıcıları kaldır, veri durur
docker compose --profile arama --profile pano --profile servis down -v    # kapsayıcıları ve BÜTÜN VERİYİ sil (geri alınamaz)
```

## Rapor ve teslim

Rapor ve sunum PDF olarak SABIS'e yüklenir. Rapordaki her sayı `kanit/` altındaki bir dosyadan gelir (yukarıdaki kanıt dizini).
Teslim etiketi: `teslim` — `git rev-parse teslim` çıktısı raporun kapağındadır.
