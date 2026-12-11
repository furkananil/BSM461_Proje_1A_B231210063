# Kanıt envanteri — 2026-12-07

Durumlar: **Yeni yakalandı** = bu turda gerçekten elde edilip dosyaya yazıldı; **Kurtarıldı** = önceki kullanıcı bildirimi/sohbetinden veya mevcut kaynaklardan alındı, ham çıktı değildir; **Eksik** = erişilebilir teslim kanıtı yok; **Bekliyor** = yapılmadı.

## Yeni yakalanan — bu tur

- `ortam.png` — 2026-12-07 22:15:32 +03:00'de alınmış gerçek Docker Desktop ekran görüntüsü. Görüntü, BSM461 compose grubunu ve beş konteynerin durmuş olduğunu gösteriyor. Stack daha sonra veri silmeden başlatıldı.
- `dogrulama/compose-baslangic.txt` — compose başlangıcı, gerçek zamanlar ve servis durumu.
- `dogrulama/hedef-ve-spark-ui-incelemesi.txt` — ilk salt-okunur inceleme girişimi; modül yolu ve UI isteği hatalarını aynen içerir.
- `dogrulama/hedef-ve-spark-ui-incelemesi-tekrar.txt` — düzeltilmiş salt-okunur kontrol. Sabit `_dogrulama` alanlarında önceden nesneler/Delta günlükleri bulundu; Spark konteynerinde yalnızca `sleep infinity` çalışıyordu, event-log/history ayarı yoktu.
- `dogrulama/dogrula-izole-araclar.txt` — yeni, run-ID'li S3 nesnesi, DuckDB Parquet nesnesi ve Kafka topic'i ile gerçek araç doğrulaması. Kafka topic'i ve DuckDB Parquet nesnesi kanıt olarak tutuldu; yalnızca bu deneyin `ham` nesnesi okunduktan sonra silindi.
- `dogrulama/dogrula-izole-spark.txt` — farklı run-ID'li hedeflerde gerçek Spark→Parquet, Delta iki sürüm/zaman yolculuğu ve Spark→Kafka okuması. Yazılar `errorifexists` ile yapıldı.
- `kirilma-deneyi/z11-s3-kesintisi.txt` — S3 kapalıyken izole Spark yazma hatası ve S3 yeniden başladıktan sonraki başarılı yaz/oku.
- `kirilma-deneyi/deney-plani.txt` — Z11 gereklilikleri, üç kırılma noktası, seçilen deney, gözlem ve önlemler.
- `olcumler.csv` — yeni izole altyapı ve Z11 ölçüm satırları eklendi.

İzole Spark ölçümü: 1.000 Parquet satırı; Delta 1.005 satır, iki sürüm, sürüm 0'da 1.000 satır; Kafka'dan 1 mesaj okundu. Spark uygulama süresi 28.547 sn. Araç doğrulaması DuckDB'den 1 satır Parquet ve Kafka'dan 1 mesaj yaz/oku geçti; script içi toplam 3.930 sn.

## Önceki oturumdan yeni yakalanmış / kurtarılmış

- `senaryo.txt` — önceki oturumda gerçek komutla yakalandı; mevcut dosya korunuyor.
- `batch/kullanici-bildirimi-kurtarilan.txt` — batch sonuçlarının önceki kullanıcı mesajından transkripsiyonu; ham Spark günlüğü değildir.
- Önceki konuşmadan kurtarılan altyapı bildirimi: Kafka/S3, DuckDB, Spark Parquet 1.000 satır, Delta zaman yolculuğu ve Kafka okuması.
- Önceki kullanıcı bildiriminden kurtarılan Bronze bildirimi: 10 olay ve checkpoint tekrarında 10 kayıt.
- Önceki kullanıcı bildiriminden kurtarılan batch sonuçları: iki 2.000.000 olay çalışması ve raporlanan sayaçlar/süreler. Ham komut günlükleri yok.
- Bu eski değerler `olcumler.csv` içinde sohbet/kullanıcı bildirimi kaynağıyla işaretli; yeni deney çıktısı gibi sunulmamıştır.

## Eksik veya erişilemeyen

- `dogrula.sh --tam` komutunun **birebir tam çıktısı** eksik. Komut çalıştırılmadı: `is/dogrula_spark.py` sabit `s3://islenmis/_dogrulama/spark` yoluna overwrite yazar ve `s3://tablolar/_dogrulama` Delta yolunu overwrite eder. Salt-okunur inceleme bu hedeflerde mevcut Parquet/Delta nesneleri ve dört Delta log sürümü buldu.
- Bunun yerine güvenli, run-ID'li alternatif çalıştırıldı; sonuçları `dogrulama/dogrula-izole-*` dosyalarında. `araclar/dogrula.py`'nin DuckDB hedefi de sabit `islenmis/_dogrulama/duckdb.parquet` olduğu için doğrudan çalıştırılmadı.
- Eski Bronze/batch Spark UI ekran görüntüleri ve uygulama kayıtları bulunamadı. Depoda `spark-ui-*.png` yok; compose'da Spark History Server yok, `spark-defaults.conf` içinde event logging/history ayarı bulunmuyor ve Spark konteynerinde eski uygulama süreci yok. Eski Spark UI kayıtları mevcut kanıtlarla geri getirilemiyor.
- Eski batch `explain()` metin çıktıları bulunamadı; depoda `explain-*.txt` yok. `toplu_is.py` tekrar çalıştırılmadı; eski batch planları geçmişe dönük üretilemez.
- `streaming/bronze-test.txt`, `streaming/checkpoint-test.txt` ve eski batch stdout/stderr günlükleri eksik; yalnızca sohbet bildirimleri mevcut.

## Mevcut durum ve sınırlar

- Bu turda `dogrula.sh --tam`, Bronze→batch veya 2M batch yeniden çalıştırılmadı.
- Üretici dosyasına, ortak Silver/Gold'a ve sabit `_dogrulama` hedeflerine yazılmadı.
- S3 outage testi sonrası Kafka, S3, Spark ve araç konteynerleri çalışır durumda; S3 healthy.
- Z11 S3 kesinti deneyi tamamlandı; yüksek yük/ geç olay testleri bekliyor.

| İstenen kanıt | Durum | Dosya / not |
|---|---|---|
| `ortam.png` | Yeni yakalandı | Docker Desktop, başlangıçta konteynerler durmuş |
| `senaryo.txt` | Önceki oturumda yeni yakalandı | `kanit/senaryo.txt` |
| `dogrula.sh --tam` tam stdout/stderr | Eksik | Güvenli eşdeğer, benzersiz hedeflerle çalıştırıldı |
| Spark UI görüntüsü, eski Bronze/batch uygulamaları | Eksik / geri getirilemiyor | History server/event log yok; eski kayıtlar yok |
| `explain-*.txt`, eski batch planları | Eksik / geri getirilemiyor | Çıktı saklanmamış; batch tekrarlanmadı |
| Eski Bronze/batch ham günlükleri | Eksik | Önceki sonuçlar sohbetten kurtarıldı |
| `olcumler.csv` | Güncel | Eski kullanıcı bildirimi ile yeni ölçümler ayrı kaynaklarda |
| Z11 deney kanıtı | Yeni yakalandı | `kirilma-deneyi/z11-s3-kesintisi.txt` |

- dogrulama/guvenli-alternatif.txt — sabit hedef riskleri, seçilen izolasyon yöntemi ve run ID'leri; dogrulama/son-durum.txt — deney sonrası servisler ve izole prefix sayıları.




## 2026-12-07 — Bronze→Batch ön kontrolü
- batch/bronze-toplu-bos-20261207.md — üretim Bronze prefix'inin salt-okunur listesi boş çıktı (0 nesne); ortak Silver, Gold, karantina ve _dogrulama Delta geçmişlerinin mevcut olduğu ayrıca doğrulandı. --input bronze kodda ortak hedeflere overwrite yaptığı için batch/üretici çalıştırılmadı.
- Bu turda yalnızca salt-okunur S3 listeleri ve Spark --help çağrısı yapıldı. Spark UI, explain(), batch günlükleri ve sayım mutabakatı üretilmedi; batch çalışmadığından uygulanamaz.
- İzole test stratejisi ve kanıt sınırları yeni batch kanıt dosyasında yazılıdır. Kaynak kod ve veri hedefleri değiştirilmedi.

## 2026-12-07 — İzole sentetik Bronze→Batch
- `batch/bronze-isolated-r20261207t2257a1.md` deney kapsamını, gerçek sayaçları, mutabakatı, S3 test prefix'lerini ve sınırlamaları kaydeder.
- `batch/bronze-isolated-r20261207t2257a1-run1..run4.stdout.log` ham Spark stdout'ları; `batch/bronze-isolated-r20261207t2257a1-explain.txt` formatted Silver/Gold planlarıdır.
- Spark UI canlı görüntüsü sohbette yakalandı; yerel PNG dosyası eksik kanıt olarak işaretlendi.
- Üretim karantina/Silver/Gold ve `tablolar/_dogrulama` Delta sürümleri değişmedi.

## 2026-12-08 — İzole Kafka → Structured Streaming → Bronze → servis doğrulaması
- `streaming/stream-bronze-r20261208t214236a.md` planı, zamanları, sayaçları, gerçek ölçümleri, sınırları ve kod değişikliklerini içerir.
- `streaming/stream-bronze-r20261208t214236a-producer.log`, `...-spark.log`, `...-verification.log`, `...-restart.log`, `stream-sinks-r20261208t214236a-{preflight,targets-precheck,mongo,elasticsearch,mongo-replay,elasticsearch-replay}.log` ham stdout ve explain kanıtlarıdır.
- Spark UI canlı görüntüsü CUA'da yakalandı ancak yerel PNG/JPEG dosyası üretilemedi; `streaming/stream-bronze-r20261208t214236a-ui-capture.txt` yakalama zamanlarını içerir. Bu dosya eksik kanıt olarak işaretlenmiştir.
- Son mutabakat: Kafka=Bronze=Mongo=ES=12; her hedefte 12 benzersiz offset/ID. Bronze restart/replay sayısı artmadı. Üretim Bronze/checkpoint 0 nesne, korunan Delta sürümleri sabit.
- Yük/tepe, geç olay, alarm, sink retry hatası, saklama ve servis SLA senaryoları test edilmedi.
