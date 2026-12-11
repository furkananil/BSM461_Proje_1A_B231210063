# BSM461 Aşama 1.7 – Görev 3A salt-okunur preflight

- Rapor: streaming-identity-A-preflight-20261211T005752+0300
- Zaman: 2026-12-11 00:57:52 Europe/Istanbul
- Repo: C:\Users\LENOVO\Desktop\baslangic_kiti\bsm461-proje-kit
- Compose: proje bsm461-lab-r20261210a05e1, dosya compose.isolated.yml
- Run-id adayı: r20261211-a-91f0c34e
- Karar: Kısmi preflight tamamlandı. A testi başlatılmadı; Kafka topic ve Mongo/ES hedef boşluğu doğrulanamadı.

## 1. Compose servis durumu

Komut:
~~~
docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml ps --all
~~~

İlk deneme izinli olmayan varsayılan yürütme bağlamında Docker API named pipe için permission denied verdi. Aynı read-only komut, Docker API erişimi için onaylı yükseltilmiş yürütmeyle tamamlandı. Servis durumu:

| Servis | Durum |
|---|---|
| araclar | Up |
| s3 | Up (healthy), host 18333 → container 8333 |
| spark | Up, host 14040 → container 4040 |
| kafka | Exited (143) |
| elasticsearch | Exited (143) |
| mongo | Exited (0) |

Servis başlatma/durdurma yapılmadı.

## 2. Compose çözümleme, volume ve portlar

Profil dışı çözümleme ve arama/servis profilleri etkin salt-okunur config çözümlemesi yapıldı:

~~~
docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml config --format json
docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml --profile arama --profile servis config --format json
~~~

Her iki çıktıda project name bsm461-lab-r20261210a05e1. Profillerle birlikte görülen servisler: araclar, elasticsearch, kafka, mongo, s3, s3-kur, spark. Çözümlenmiş izole volume adları:

- kafka-veri → bsm461-lab-r20261210a05e1_kafka-veri
- s3-veri → bsm461-lab-r20261210a05e1_s3-veri
- spark-ivy → bsm461-lab-r20261210a05e1_spark-ivy
- mongo-veri → bsm461-lab-r20261210a05e1_mongo-veri
- mongo-configdb-veri → bsm461-lab-r20261210a05e1_mongo-configdb-veri
- es-veri → bsm461-lab-r20261210a05e1_es-veri

İzole ağ: bsm461-lab-r20261210a05e1_default. Çözümlenmiş host portları: Kafka 19092, S3 18333, Spark UI 14040, Mongo 12717, Elasticsearch 19200. Araçlar/repo ve Spark config mount'ları read-only; kalıcı servis volume'ları yukarıdaki izole proje adıyla çözümleniyor. Orijinal Compose/volume'lar okunmadı veya değiştirilmedi; bu preflight hiçbir volume içeriğine erişmedi.

## 3. Kafka

Read-only broker API komutu denendi:

~~~
docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:29092
~~~

Çıktı: service "kafka" is not running (exit code 1). Kafka exited (143) olduğundan broker erişimi ve topic envanteri doğrulanamadı. Hedef topic bsm461-test-stream-r20261211-a-91f0c34e için “yok/boş” sonucu çıkarılamaz. Topic list/describe/offset komutları çalıştırılmadı. Kafka başlatılmadı.

## 4. S3 health ve A prefix envanteri

araclar konteynerinden yalnız read-only kontroller yapıldı. Health endpoint HTTP 200 verdi; bucket listesi ham, islenmis, tablolar:

~~~
S3_HEALTH_HTTP 200
BUCKETS ham,islenmis,tablolar
PREFIX islenmis/_test/streaming/r20261211-a-91f0c34e/ COUNT 0 BYTES 0
~~~

Aşağıdaki prefix'ler ayrı ayrı listelendi; her biri 0 nesne/0 bayt:

- islenmis/_test/streaming/r20261211-a-91f0c34e/bronze/
- islenmis/_test/streaming/r20261211-a-91f0c34e/checkpoint-bronze/
- islenmis/_test/streaming/r20261211-a-91f0c34e/checkpoint-mongo/
- islenmis/_test/streaming/r20261211-a-91f0c34e/checkpoint-es/

Sonuç: S3 üzerinden bu dört hedefin boşluğu doğrudan doğrulandı. Listeleme dışında S3'e yazma/silme yapılmadı. Mongo ve ES checkpoint'lerinin ayrı path'lerde olması önerilen düzenle uyumlu; şu an ikisi de boş.

## 5. MongoDB ve Elasticsearch sink hedefleri

Compose durumunda Mongo Exited (0), Elasticsearch Exited (143). Koleksiyon bsm461_test.bsm461-test-r20261211-a-91f0c34e ve index bsm461-test-r20261211-a-91f0c34e servisler kapalı olduğundan sorgulanamadı. Boş oldukları doğrulanmadı; hedeflerin mevcut olup olmadığı belirsiz ve bu hedefleri kullanmak şu an engelli. Hiçbir servis başlatılmadı.

## 6. Hedef bazında preflight kararı

| Hedef | Bulgular | Durum |
|---|---|---|
| Compose proje/config/volume adları | İzole proje ve izole adlı volume/network çözümlemesi doğrulandı | Doğrulandı |
| Kafka topic | Broker kapalı; topic listesi/offset okunamadı | Doğrulanamadı, engelli |
| Bronze S3 prefix | 0 nesne, 0 bayt | Boş olduğu doğrulandı |
| Bronze checkpoint prefix | 0 nesne, 0 bayt | Boş olduğu doğrulandı |
| Mongo sink checkpoint | 0 nesne, 0 bayt | Boş olduğu doğrulandı |
| Elasticsearch sink checkpoint | 0 nesne, 0 bayt | Boş olduğu doğrulandı |
| Mongo collection | Mongo kapalı | Boşluğu doğrulanamadı, engelli |
| Elasticsearch index | Elasticsearch kapalı | Boşluğu doğrulanamadı, engelli |

## 7. Sonuç ve durdurma kararı

A run'ının bütün hedefleri doğrulanmadı: S3 output/checkpoint hedefleri boş, fakat Kafka topic ile Mongo collection ve Elasticsearch index durumu bilinmiyor. Kullanıcı talimatı gereği hedeflerin tamamı doğrulanmadığında A testi başlatılmamalı.

Bu görevde producer, Spark job, gateway, fixture helper veya test verifier çalıştırılmadı; topic oluşturulmadı; Mongo/ES yazımı yapılmadı. Kod/Compose değiştirilmedi. Önceki batch, dimension, Bronze, Delta, checkpoint ve _dogrulama yollarına dokunulmadı. B testi başlatılmadı. Commit/push, cleanup, prune, down veya volume işlemi yapılmadı.

Devam ön koşulu: ayrı kullanıcı değerlendirmesi. Kafka/Mongo/ES servislerini başlatmak bu onayın kapsamına dahil değildir; yeni talimat olmadan başlatılmayacak.
