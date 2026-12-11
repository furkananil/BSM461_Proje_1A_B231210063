# Kafka → Spark Structured Streaming → Bronze → servis deneyi

- Run ID: `r20261208t214236a`
- Test topic: `bsm461-test-stream-r20261208t214236a` (1 partition, replication factor 1)
- İzole Bronze: `s3a://islenmis/_test/streaming/r20261208t214236a/bronze/`
- Checkpoint'ler: aynı run prefix'i altında `checkpoint/`, `checkpoint-mongo/`, `checkpoint-mongo-replay/`, `checkpoint-elasticsearch/`, `checkpoint-elasticsearch-replay/`
- Servis hedefleri: MongoDB `bsm461_test.bsm461-test-stream-r20261208t214236a`; Elasticsearch `bsm461-test-stream-r20261208t214236a`
- Başlangıç: 2026-12-08 21:42:36 +03 (run kimliği oluşturulurken). Son sink replay doğrulaması: 22:17:26 +03.

## Güvenli plan ve ön kontroller

Salt-okunur incelemede `is/akis_iskelet.py`, `araclar/uretici.py`, compose servisleri, README, `kanit/` ve senaryo kartı okundu. Üretici kodu değiştirilmedi; şablonun üreticisi kullanıldı. Test topic'i ve run hedefleri ilk kontrolde mevcut değildi. Üretim satış Bronze ve checkpoint prefix'lerinde 0 nesne vardı. Karantina/Silver/Gold Delta sürümleri 0–1; `tablolar/_dogrulama` sürümleri 0–3 idi. Mevcut tüketici grubu/işlem kontrolünde bu topic için aktif consumer yoktu.

Üretim için `satislar`, ortak tablolar ve `_dogrulama` yerine yeni topic, `_test/streaming/<run-id>` arşivi/checkpoint'leri ve yeni Mongo/ES hedefleri seçildi. MongoDB ve Elasticsearch ilk defa profille başlatıldı; önceden var olan Kafka/S3/Spark/araç servislerine ve volume'larına silme/overwrite uygulanmadı. Sink gateway yalnızca compose ağı içinde `araclar:8765` adresinde çalıştı; host portu açılmadı. Mongo/ES için izole koleksiyon ve indeksler ilk sink öncesi yoktu.

## Uygulama ve sonuçlar

Üretici komutu:

```text
docker compose exec -T araclar python /kit/araclar/uretici.py --grup B231210063 --sablon satis --konu bsm461-test-stream-r20261208t214236a --hiz 4 --sure 3 --gec-orani 0 --gec-en-fazla-dk 0 --kirli-orani 0 --tekrar-orani 0 --acks all
```

Topic 21:44:05'te oluşturuldu. Üretici 21:44:07–21:44:09 arasında 12 olay üretti ve 0 koduyla çıktı. `acks=all`, idempotent producer açık. Başlangıçta bir kez `Coordinator load in progress` uyarısı görüldü; üretim tamamlandı. Bu küçük 4 olay/sn ayarı senaryo yük testi değildir.

Bronze komutu:

```text
docker compose exec -T spark /kit/bin/spark-submit /kit/is/akis_iskelet.py --sablon satis --cikti bronze --konu bsm461-test-stream-r20261208t214236a --starting-offsets earliest --bronze-yolu s3a://islenmis/_test/streaming/r20261208t214236a/bronze/ --checkpoint-yolu s3a://islenmis/_test/streaming/r20261208t214236a/checkpoint/ --tek-sefer
```

Spark 21:45:08–21:45:23 arasında tamamlandı (exit 0). Formatted `explain()` planı ham Kafka kaydı ve broker metaverisini JSON parse/filtre/tekilleştirme olmadan arşivlediğini gösteriyor. Bağımsız okuma: 1 Parquet dosyası, 12 satır, 12 benzersiz topic/partition/offset (0–11), ham bayt/metin eşleşmesi doğru. Bronze arşivi ile checkpoint ayrı.

Aynı checkpoint ile sürekli query yeniden başlatıldı (Spark sorgu başlangıcı 21:47:53 +03); Spark UI ekranında bir aktif sorgu `RUNNING` olarak görüldü ve görüntü sohbette yakalandı. Aynı topic'te yeni offset olmadığından son arşiv sayısı 12 kaldı. Sorgu, görüntü alındıktan sonra yalnızca test sorgusunun PID'lerine TERM gönderilerek durduruldu. Görüntünün `kanit/` altına dosya aktarımı için sonradan yapılan deneme eski sayfa durumunu gösterdi ve dosya üretemedi; bu yüzden yerel görsel kanıt eksik. Son kontrolde aktif Spark submit süreci yoktu.

Mongo sink 22:14:49–22:15:07; replay 22:15:51–22:16:10. Elasticsearch sink 22:16:30–22:16:46; replay 22:17:09–22:17:26. Dört Spark availableNow çalışmasının her biri 12 kaydı `attempt=1` ile gönderdi. Mongo ve ES replay ayrı, boş checkpoint'lerden başladı; deterministik `doc_id=topic:partition:offset` upsert kullanıldı. Replay öncesi/sonrası iki hedefte de 12 kayıt ve 12 benzersiz ID kaldı. Sink sayımları: kaynak 12 = Bronze 12 = Mongo 12 = Elasticsearch 12.

İlk Mongo çalıştırması sink yazımına geçmeden analiz planı hatasıyla başarısız oldu; alias düzeltildi, ardından başarılı oldu. İlk hata aynı ham logda saklı. Bu, otomatik sink retry testi değildir. Başarılı sink batch'lerinin hepsi `attempt=1`; gateway'in üç denemeli artan bekleme politikası tanımlı, fakat hata sonrası yeniden deneme davranışı bu deneyde zorlanmadı.

## Ölçümler ve sınırlar

- Kafka broker kayıt zamanı → Bronze `archived_at` farkı, 12 kayıt: p50 **71,720 ms**, p95 **72,721 ms**, p99 **72,721 ms**, max **72,721 ms**. Üretici bittikten yaklaşık 59 sn sonra Spark başlatıldığı için bu, kuyrukta bekleyip arşive yetişme gözlemidir; sürekli canlı akış alarm gecikmesi değildir.
- Mongo `find_one` (100 istek, araç konteynerinden, tek belge): p50 **0.226 ms**, p95 **0.421 ms**, p99 **0.514 ms**.
- Elasticsearch `GET` (100 istek, araç konteynerinden, tek belge): p50 **2.963 ms**, p95 **4.639 ms**, p99 **5.373 ms**. ES `count` p99 ayrıca **11.160 ms** (100 istek).
- Servis süreleri yerel, sıcak, 12 belgeli küçük kümede istemciden ölçüldü; servis p99 ≤2000 ms senaryo gereksiniminin yük altı doğrulaması sayılmaz.
- 40 olay/sn ortalama, 320 olay/sn tepe, ≤30 sn alarm, %5'in 30 dk geç gelmesi, geç olay düşürmeme, 30 günlük saklama, hata sonrası sink retry ve dayanıklılık/yük davranışları denenmedi. Geç oranı, kirli kayıt ve tekrar oranı sıfır ayarlandı. Topic tek bölümlü ve RF=1.

## Korunan alanların son kontrolü

Üretim `islenmis/bronze_akis/satis/` ve `islenmis/_checkpoint/satis/` hâlâ 0 nesne. Karantina/Silver/Gold Delta logları hâlâ `[0,1]`; `_dogrulama` hâlâ `[0,1,2,3]`. Bütün akış nesneleri yalnızca `_test/streaming/r20261208t214236a/` altında. Ortak Silver/Gold/karantina ve `tablolar/_dogrulama` yoluna yazılmadı.

## Değişen dosyalar

- `is/akis_iskelet.py`: Bronze için formatted explain; izole Mongo/Elasticsearch seçenekleri, test hedefi ve checkpoint doğrulaması, Kafka offset tabanlı kimlik, availableNow ve gateway çağrısı/retry.
- `araclar/servis_sink_gateway.py`: yalnızca `bsm461-test-*` hedefine izin veren, Mongo replace-upsert ve ES bulk upsert yapan iç ağ gateway'i; host'a port yayımlanmıyor.
- `README.md`: izole sink örneği ve çalıştırma yönergeleri.
- `kanit/streaming/` ve `kanit/KANIT_ENVANTERI.md`, `kanit/olcumler.csv`: ham loglar, explain, ölçümler ve bu rapor.

## Kanıt durumu

Ham producer, Spark, Mongo/ES sink ve replay logları bu klasörde; preflight ve hedef kontrolleri de kaydedildi. Spark UI görüntüsü canlı CUA ekranında yakalandı ve `RUNNING` durumunu gösterdi, ancak görüntüyü `kanit/` altına PNG/JPEG dosyası olarak aktarmak mümkün olmadı. `stream-bronze-r20261208t214236a-ui-capture.txt` yakalama sorgusunun başlangıç/durdurma zamanlarını içerir; görsel dosya eksik kanıttır. İki sink'in formatted `explain()` metinleri kendi Spark loglarındadır.

