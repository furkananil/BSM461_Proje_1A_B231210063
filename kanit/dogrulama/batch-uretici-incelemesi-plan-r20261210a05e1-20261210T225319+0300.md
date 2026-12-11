# BSM461 Aşama 1.2 — Batch üretici ve yazma hedefi incelemesi

- Zaman: 2026-12-10T22:53:19+03:00 (Europe/Istanbul)
- Repo: `bsm461-proje-kit`; Compose projesi `bsm461-lab-r20261210a05e1`; dosya `compose.isolated.yml`.
- Kapsam salt okunur inceleme ve planlamadır. Üretici/Spark işi çalıştırılmadı, S3'e yazılmadı, servis başlatılmadı.
- `araclar/uretici.py` ve `is/toplu_is.py` değiştirilmedi; Git durumunda bu iki dosyada değişiklik yok.
- Bulgular: **Doğrudan doğrulandı**, **Geçmiş kanıt**, **Erişilemedi**, **Belirsiz**.

## 1. Üreticinin gerçek davranışı

**Doğrudan doğrulandı (kod):**

| Argüman | Varsayılan / işlev |
|---|---|
| `--sablon` | Zorunlu; log/satis/iot/haber. |
| `--grup` | Varsayılan yok; boşsa `ORNEK` uyarısı ve örnek veri. Kod 4–20 harf/rakam olmalı. Aynı grup veri ayarlarını ve varsayılan tohum değerini belirler. |
| `--toplu` | `0`; pozitif değer batch'i, `0` akış kipini seçer. |
| `--gun` | `7`; batch tarih sayısı. |
| `--ekle` | Kapalı; açılırsa `ham/<şablon>/` altını üretim başında silmez. |
| `--kirli-orani` / `--tekrar-orani` | Her ikisi `0.002`. Alanı silme/null yapma ve aynı olay satırını tekrarlama oranları. |
| `--tohum` | Varsayılan grup kodundan. |
| `--hiz` / `--sure` / `--konu` | Akış için sırasıyla 20/sn, 0=süresiz, şablonun varsayılan konusu. |
| `--gec-orani` / `--gec-en-fazla-dk` | Varsayılanları grup senaryo kartından alır; batch satış kipinde geç varış üretmez. |
| `--acks` / `--idempotent-kapali` | Akış producer ayarları; batch'te kullanılmaz. |

`--gun 14`, çalıştırma anındaki UTC gün başlangıcını bitiş alıp önceki 14 tam UTC tarihi işler. Örneğin 2026-12-10 UTC çalıştırmasında 2026-11-26…2026-12-09. Günlük taban kotaları grup `gun_agirlik` değerleriyle paylaştırılır; küsurat kalanı son güne eklenir.

Satış JSON alanları `olay_zamani`, `siparis_id`, `magaza_id`, `urun_id`, `adet`, `birim_fiyat`, `tur`. UTF-8, sıkıştırılmamış JSONL; tarih başına bir anahtar `satis/tarih=YYYY-MM-DD/parca-<8hex>.jsonl`. İki milyon toplam kota için 14 JSONL dosyası beklenir. Satış şablonu ayrıca 3 sabit CSV anahtarı yazar: `satis_baslangic_stok.csv`, `boyut/satis/urunler.csv`, `boyut/satis/magazalar.csv`. Dolayısıyla ilk başarılı çalıştırma toplam 17 nesne üretir; yalnızca 14'ü istenen `satis/` prefix'i altındadır. Boyut/byte koddan kesin belirlenemez; sonradan ölçülmelidir.

**Doğrudan doğrulandı (kayıt/tekrar):** `--toplu 2000000`, 2.000.000 günlük kota satırına göre çalışır; tekrar satırları bu kotaya dahildir. Döngüde gün sonu tekrarının kota eşiğini aşması nedeniyle JSONL satır toplamı 2.000.000 ile en çok 2.000.014 olabilir. Bu, 2.000.000 benzersiz olay garantisi değildir. Tekrar aynı `siparis_id` ve JSON içeriğini taşır; sayaç süreç başına sıfırlanır.

**Doğrudan doğrulandı (silme/hata):** Başta `ham` bucket'ında `satis/` prefix'i listelenir. `--ekle` yoksa bulunan nesneler 1000'lik gruplarla `delete_objects` kullanılarak silinir. `--ekle` bu silmeyi atlar, ancak sabit stok/boyut CSV anahtarlarına yapılan `put_object` çağrıları yine overwrite eder. Günlük JSONL anahtarları UUID içerir; tekrar çalıştırma yeni key'ler ekleyebilir.

Batch producer'da uygulama düzeyi retry/backoff/rollback yok; `put_object` hatası yakalanmıyor. Kısmi hata sonrası dosyalar kalabilir. Botocore'un SDK varsayılan retry'si olabilir ama kod açık ayar yapmıyor. Hata sonrası komut otomatik tekrarlanmamalıdır.

## 2. İzole S3 hedefinin doğrulanması

**Doğrudan doğrulandı (statik):** `araclar/ortak.py`, `S3_ADRES` env değişkenini kullanır; yoksa `http://s3:8333` varsayılanıdır. `s3()` bu endpoint'e boto3 bağlar; kimlik bilgisi/server config `ortak.py` ve `araclar/s3.json` kaynaklıdır. Üretici `ortak.s3()` çağırır; bucket/key sabit `ham` ve `satis/...`, üreticide endpoint/bucket/prefix CLI seçeneği yok.

`compose.isolated.yml` project name `bsm461-lab-r20261210a05e1`; `araclar` ve `s3` aynı proje bridge ağına, S3 de servis DNS alias'ı `s3` ile eklenir. Harici network/orijinal proje ağı tanımı yok. Beklenen ana olay hedefi `s3://ham/satis/`; 3 yardımcı CSV aynı izole `ham` bucket'ının sabit key'lerine `satis/` dışında yazılır.

**Geçmiş kanıt:** [Aşama 1.1 S3 bucket kanıtı](s3-bucket-bootstrap-r20261210a05e1-20261210T181510+0300.txt), 2026-12-10 18:16+03'te `IsLeader=true`, tam bucket kümesi `ham/islenmis/tablolar` ve üçünde de 0 nesne/0 bayt gösterdi. Önceki canlı ağ envanteri S3 `172.19.0.3` ve araçlar `172.19.0.4` adreslerini aynı `bsm461-lab-r20261210a05e1_default` ağına bağladı.

**Erişilemedi (bu incelemede canlı):** `docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml exec ... araclar ...` `service "araclar" is not running` döndürdü. `ps --all`: araclar/S3/Spark `Exited (137)`, Kafka/Elasticsearch `Exited (143)`, MongoDB `Exited (0)`; izole network'te bağlı konteyner yok. Güvenlik sınırı gereği başlatılmadı. Güncel env, DNS, health ve `ham/satis/` prefix'i tekrar ölçülemedi. Statik yönlendirme izole servisi gösteriyor; son canlı doğrulama geçmiş kanıttır, bugünkü endpoint/prefix durumu değildir.

## 3. Batch kodunun yazma davranışı

**Doğrudan doğrulandı (`is/toplu_is.py`):**

- `--input` zorunlu: `toplu` veya `bronze`.
- `--input toplu` girdisi sabit `s3a://ham/satis/`; `--bronze-path` burada etkisizdir.
- `--input bronze` varsayılan `s3a://islenmis/bronze_akis/satis/` okur; `--bronze-path` bunu değiştirir. Kaynak path için `_test` kısıtı yoktur.
- `--output-prefix` yoksa quarantine `s3a://islenmis/karantina/satis/`, Silver `s3://tablolar/satis/silver`, Gold `s3://tablolar/satis/gold`; üçü de Delta `mode("overwrite")` kullanır.
- `--output-prefix` yalnızca `s3a://tablolar/_test/bronze-batch/<run-id>` kökünü ve `[A-Za-z0-9][A-Za-z0-9._-]{0,63}` run-id biçimini kabul eder. Alt hedefler `<prefix>/quarantine`, `<prefix>/silver`, `<prefix>/gold`; bunlar da `overwrite` yazar.

Bu test kısıtı yalnızca çıktı kökünün sözdizimini doğrular; run-id'nin yeni/benzersiz olduğunu veya hedefin boş olduğunu kontrol etmez. `--bronze-path` de production dahil serbest path kabul eder. Benzersiz run-id ve boş alt hedefler ayrıca preflight edilmelidir.

## 4. Önerilen üretim komutu

**Henüz çalıştırılmadı.** Güncel konteynerler durmuş ve gerçek grup kodu belirtilmemiştir. Önce ayrı onayla sadece gerekli izole servisleri açıp S3 preflight gerekir. `araclar` Compose'ta Kafka ve S3 health'e bağlıdır; Kafka bu açılışta dependency olur.

### Gelecekteki salt okunur preflight

```powershell
docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml up -d kafka s3 araclar

docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml exec -T -e S3_ADRES=http://s3:8333 araclar python -c "import sys,socket;sys.path.insert(0,'/kit/araclar');from ortak import S3_ADRES,s3;c=s3();print('endpoint',S3_ADRES,'dns',socket.gethostbyname('s3'));print('buckets',sorted(x['Name'] for x in c.list_buckets().get('Buckets',[])));print('sales',c.list_objects_v2(Bucket='ham',Prefix='satis/',MaxKeys=20).get('Contents',[]));print('stock',c.list_objects_v2(Bucket='ham',Prefix='satis_baslangic_stok.csv',MaxKeys=2).get('Contents',[]));print('dimensions',c.list_objects_v2(Bucket='ham',Prefix='boyut/satis/',MaxKeys=20).get('Contents',[]))"
```

Preflight'te health lider olmalı; bucket kümesi tam `ham`, `islenmis`, `tablolar` olmalı; `ham/satis/`, başlangıç stoku ve boyut prefix'i boş olmalı. Beklenmeyen bucket/nesne veya S3 IP'sinin izole network'teki S3 konteyneriyle eşleşmemesi halinde durulmalı. `S3_ADRES` komutta açık verilir; eski Compose endpoint'i seçilmez.

### Üretici — kontrollü ilk çalıştırma

Producer için run-id/prefix seçeneği olmadığından güvenlik, izole endpoint ve temiz `ham` hedeflerine bağlıdır. `--ekle` silme dalını kapatır. Yardımcı CSV sabit key'leri hâlâ overwrite edebileceğinden preflight'te yoklukları şarttır.

```powershell
$GRUP = '<GERCEK_GRUP_KODU>'  # gerçek alfanümerik grup koduyla değiştir

docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml exec -T -e S3_ADRES=http://s3:8333 araclar python araclar/uretici.py --grup $GRUP --sablon satis --toplu 2000000 --gun 14 --kirli-orani 0.002 --tekrar-orani 0.002 --ekle
```

### Üretim sonrası — salt okunur S3 sayımı

Aşağıdaki komut S3 object size toplamlarını ve JSONL satır sayısını ölçer; gövdeler yalnızca akış halinde okunur:

```powershell
docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml exec -T -e S3_ADRES=http://s3:8333 araclar python -c "import sys;sys.path.insert(0,'/kit/araclar');from ortak import s3;c=s3();p=c.get_paginator('list_objects_v2');x=[o for pg in p.paginate(Bucket='ham',Prefix='satis/') for o in pg.get('Contents',[])];lines=sum(sum(1 for _ in c.get_object(Bucket='ham',Key=o['Key'])['Body'].iter_lines()) for o in x);print('jsonl_files',len(x),'object_bytes',sum(o['Size'] for o in x),'jsonl_lines',lines);print([(o['Key'],o['Size']) for o in x])"
```

Beklenti 14 JSONL, yaklaşık/fiilen 2.000.000 kotaya göre satır (en çok 14 günlük aşım), ayrıca 3 sabit CSV; gerçek bayt/satır/tekrar sayısı yalnızca bu ölçüm ve üretici logundan raporlanmalıdır.

### Sonraki batch — ayrı izin ve ayrı iş

```powershell
$RUN_ID = 'r20261210-batch2m14d-a1'  # prefix doluysa başka geçerli benzersiz değer seç

docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml up -d spark
docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml exec -T spark spark-submit is/toplu_is.py --input toplu --output-prefix "s3a://tablolar/_test/bronze-batch/$RUN_ID"
```

Spark config S3A endpoint'ini `http://s3:8333` tanımlar. Bu batch, izole `ham/satis/` verisini okuyup `tablolar/_test/bronze-batch/$RUN_ID/{quarantine,silver,gold}` altına Delta yazar. Üç hedef prefix önceden boş doğrulanmalı; yeni run-id kullanılmalı. Bu komut ve Spark işi çalıştırılmadı.

## 5. Olası riskler

1. Güncel canlı S3 prefix durumu **erişilemedi**; geçmişte boştu, şimdi preflight tekrarlanmalı.
2. Üretici `satis/` dışında üç sabit key'e de yazar.
3. `--ekle` kapalıyken `ham/satis/` altını siler; açıkken silme yoktur fakat tekrar çalıştırma yeni günlük key'ler ekleyebilir ve sabit CSV'leri overwrite edebilir.
4. Kısmi başarısızlık sonrası rollback yok; otomatik retry veya doğrudan tekrar çalıştırma güvenli değildir.
5. İki milyon, benzersiz olay sayısı garantisi değil JSON satırı kotasıdır; tekrarlar kotanın içinde, son günlük sınırda toplam en çok 14 satır aşımı olabilir.
6. Producer target prefix'i sabittir; yanlış endpoint tüm üretimi yanlış S3'e yönlendirir.
7. Batch'in `_test` doğrulaması yalnızca `--output-prefix` şekli içindir; uniqueness/boşluk kontrolü yoktur. Varsayılan quarantine/Silver/Gold ortak production path'lerine overwrite yapar.
8. Gerçek nesne boyutu, çalışma süresi ve gerçek tekrar/satır sayısı bu plan aşamasında ölçülmedi.

## 6. Üretime geçmek için gerekli ön koşullar

1. Gerçek grup kodu sağlanmalı; kod içindeki örnek değer kullanılmamalı.
2. İzole Kafka/S3/araçlar servislerinin ayrıca onaylı açılışı yapılmalı; Spark yalnız batch aşamasında açılmalı. Bu incelemede hiçbir servis başlatılmadı.
3. S3 health, `S3_ADRES`, `s3` DNS/IP ve izole network üyeliği canlı doğrulanmalı.
4. Bucket kümesi tam beklenen üç bucket olmalı. `ham/satis/` ve üç yardımcı sabit key yok/boş olmalı; aksi durumda üretim engellenmeli.
5. Producer `--ekle` ile bir defa çalıştırılmalı. Hata olursa tekrar çalıştırmadan önce kısmi `ham` içeriği incelenmeli.
6. JSONL dosya sayısı, satırlar, duplicate kimlikler, CSV key'leri ve toplam byte ölçülüp kaydedilmeli.
7. Batch için `tablolar/_test/bronze-batch/<run-id>/{quarantine,silver,gold}` hedefleri boş ve run-id benzersiz doğrulanmalı; Spark işi ayrıca onaylanmalı.

**Sonuç:** Bu görev yalnızca kod/konfigürasyon incelemesi ve planlama olarak kaldı. Güncel S3 ve araç konteynerleri durmuş olduğundan canlı endpoint/prefix doğrulanamadı; üretici çalıştırması şimdilik **engelli**. Önce ayrıca onaylı izole servis açılışı ve canlı preflight gerekir.
Üretim sonrası `ham` bucket'ının yardımcı CSV'ler dahil genel nesne sayısı ve toplam byte miktarı için ayrıca şu salt okunur sorgu kullanılmalıdır:

```powershell
docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml exec -T -e S3_ADRES=http://s3:8333 araclar python -c "import sys;sys.path.insert(0,'/kit/araclar');from ortak import s3;c=s3();x=[o for pg in c.get_paginator('list_objects_v2').paginate(Bucket='ham') for o in pg.get('Contents',[])];print('ham_objects',len(x),'ham_bytes',sum(o['Size'] for o in x));print([(o['Key'],o['Size']) for o in x])"
```
