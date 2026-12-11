# BSM461 Aşama 1.7 – Görev 3A preflight sonucu

- Aday run-id: r20261211-a-91f0c34e
- Rapor zamanı: 2026-12-11 00:51:14 Europe/Istanbul
- Repo: C:\Users\LENOVO\Desktop\baslangic_kiti\bsm461-proje-kit
- Compose proje/dosyası: bsm461-lab-r20261210a05e1 / compose.isolated.yml
- Sonuç: BLOCKED — salt okunur preflight Docker API erişim engeli nedeniyle tamamlanamadı.
- Deney başlatılmadı.

## Denenen preflight

İlk çağrı varsayılan ChatGPT proje çalışma dizininde çalıştı; orada compose.isolated.yml bulunmadığı için Compose dosyası açılamadı. Hiçbir Docker API işlemi gerçekleşmedi.

Doğru repo çalışma dizininden şu salt okunur komut çalıştırıldı:

~~~
docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml ps --all
~~~

Çıktı/exit code:

~~~
permission denied while trying to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine
exit code: 1
~~~

Komutun araç dönüşündeki wall time değeri 0.992 saniyedir. Başlangıç anı ayrı bir zamanlayıcıyla kaydedilmedi; bu nedenle yapay start timestamp oluşturulmamıştır.

## Güvenlik kararı ve yapılmayan işlemler

Kullanıcı talimatındaki “Docker named pipe erişimi reddedilirse dur” koşulu gerçekleşti. Bu nedenle:

- Compose proje/container/volume eşleşmesi, health, mount ve portlar doğrulanamadı.
- Kafka broker/topic/partition/offset envanteri alınmadı.
- A topic'inin varlığı/boşluğu doğrulanmadı ve topic oluşturulmadı.
- S3 Bronze/checkpoint prefix'leri listelenmedi ve boşlukları doğrulanamadı.
- Mongo collection ve Elasticsearch index envanteri alınmadı.
- Tests/ altına yardımcı kod yazılmadı.
- Producer, Spark job veya sink gateway çalıştırılmadı.
- Checkpoint/S3/Kafka/servis verisine yazılmadı; servis başlatılmadı/durdurulmadı.
- B veya sonraki deneyler başlatılmadı.
- Commit/push, cleanup, prune veya volume işlemi yapılmadı.

Hedeflerin boşluğu ve izolasyonu kanıtlanamadığı için bu run için sonraki tüm adımlar engellidir. Docker erişimi düzeldiğinde yeni uygulama onayı kapsamında aynı run-id adayının bütün hedeflerde boşluğu tekrar salt okunur doğrulanmalı; herhangi biri mevcutsa yeni run-id seçilmelidir. Bu rapor bir deney sonucu değil, engellenmiş preflight kaydıdır.

