# Bronze→Batch ön kontrolü — 2026-12-07

## Karar
Üretim Bronze girdisi boş olduğundan batch işi başlatılmadı. Üretici çalıştırılmadı ve üretim verisi üretilmedi. Ortak Silver, Gold, karantina ve tablolar/_dogrulama hedeflerine bu çalışma sırasında yazılmadı.

## Zamanlar (Europe/Istanbul, +03:00)
- Üretim Bronze salt-okunur listeleme: 2026-12-07 22:40:45.948–22:40:46.607.
- Delta hedeflerinin ve Spark CLI yardımının son salt-okunur kontrolü: 2026-12-07 22:42:16.245–22:42:20.556.
- S3 hedef listeleme ara kontrolü: 2026-12-07 22:41:49.405–22:41:50.366.
- Diğer shell çağrılarının başlangıç/bitiş zamanı araç çıktısında yakalanmadı; geriye dönük tahmin edilmedi.

## Komutlar
Üretim Bronze kontrolü (salt-okunur, içerik indirilmedi):
    docker exec bsm461-araclar python -c "<boto3 S3 list_objects_v2 paginator; Bucket=islenmis, Prefix=bronze_akis/satis/>"
Yerel S3 hesabı yapılandırılmış erişim anahtarlarıyla kullanıldı; anahtar değerleri kanıt dosyasına yazılmadı.

Ortak Delta günlükleri (salt-okunur):
    docker exec bsm461-araclar python -c "<boto3 list_objects_v2 for Delta log prefixes>"
CLI seçenekleri (Spark uygulaması çalıştırılmadan):
    docker exec bsm461-spark /opt/spark/bin/spark-submit /kit/is/toplu_is.py --help
Kaynak incelemesi:
    Get-Content is/toplu_is.py

## Ham terminal çıktıları

### Üretim Bronze listesi
    {"bucket": "islenmis", "prefix": "bronze_akis/satis/", "object_count": 0, "objects": [], "truncated": false}
    READ_ONLY_CHECK_START=2026-12-07T22:40:45.948+03:00
    READ_ONLY_CHECK_END=2026-12-07T22:40:46.607+03:00
    EXIT_CODE=0

İlk deneme, container içindeki boto3 varsayılan kimlik bilgisi bulamadığı için NoCredentialsError ile bitti; nesne listelemedi ve hiçbir değişiklik yapmadı. Proje S3 erişim kimlik bilgileri kullanılarak salt-okunur listeleme tekrarlandı ve başarılı oldu.

### Ortak hedeflerde Delta geçmişi
    tablolar/satis/silver/_delta_log/: version 0, version 1
    tablolar/satis/gold/_delta_log/: version 0, version 1
    tablolar/_dogrulama/_delta_log/: version 0, version 1, version 2, version 3
    islenmis/karantina/satis/_delta_log/: version 0, version 1
Her hedefte Delta günlük nesneleri bulundu; bu hedefler mevcut ve korunmalıdır.

### CLI yardımı
    usage: toplu_is.py [-h] --input {toplu,bronze}
    --input {toplu,bronze}
      toplu: ham/satis; bronze: islenmis/bronze_akis/satis
    EXIT_CODE=0

Önce host Python ile python is/toplu_is.py --help denendi; pyspark host ortamında kurulu olmadığından ModuleNotFoundError verdi. Aynı salt-okunur yardım Spark konteynerindeki spark-submit ile başarılı alındı. Spark işi/veri yazımı başlamadı.

## Kod davranışı doğrulaması
is/toplu_is.py içinde:
- --input bronze sabit s3a://islenmis/bronze_akis/satis/ girdisini seçiyor.
- Karantina, Silver ve Gold hedefleri sabit: s3a://islenmis/karantina/satis/, s3a://tablolar/satis/silver, s3a://tablolar/satis/gold.
- Üç yazım da mode("overwrite") kullanıyor.
Boş Bronze ile komutu çalıştırmak ortak Delta çıktılarını boş veriyle yeniden yazma riski taşır. Bu yüzden komut çalıştırılmadı.

## Ölçüm ve mutabakat
- Bronze nesne sayısı: 0.
- Batch satır sayıları, karantina, tekilleştirme, Silver/Gold sayıları ve mutabakat: ölçülmedi; pipeline çalıştırılmadı.
- 0 Bronze nesnesini 0 işlenmiş satır olarak raporlamıyorum; batch davranışı çalıştırılarak gözlenmedi.

## Güvenli sonraki test stratejisi
1. Girdiyi ve üç çıktıyı CLI parametresi yap: Bronze girdi yolu, quarantine, Silver ve Gold çıkış yolları. Mevcut ortak hedef varsayılanlarını değiştirme.
2. Üretim üreticisini kullanmadan küçük, elle tanımlanmış JSONL fixture'ını benzersiz satis-test/<run-id>/ girdisine yaz; önce prefix'in boş olduğunu salt-okunur doğrula.
3. Aynı run-id altında quarantine, Silver ve Gold test çıktıları kullan; her hedefi önceden boş doğrula ve errorifexists uygula. tablolar/_dogrulama, ortak satış Silver/Gold ve üretim karantinasını kullanma.
4. Spark işi çalışırken Spark UI ekran görüntüsünü al; sorgular için explain("formatted") metnini ayrı dosyalara kaydet.
5. Ham JSONL satır sayısı = geçersiz/karantina + geçerli tekilleştirme öncesi; Silver = geçerli tekilleştirme sonrası; Gold olay toplamı = Silver olay toplamı eşitliklerini ölç ve kaydet.
6. Tekrar çalıştırma deneyi için yeni run-id kullan; ilk run çıktısını overwrite etme.
Bu strateji henüz uygulanmadı; yeni kanıt veya batch sonucu değildir.

## Kanıt sınırları
- Spark UI ekran görüntüsü: yok; hiçbir Spark uygulaması başlatılmadı.
- explain(): yok; Spark sorgusu çalıştırılmadı.
- Ham batch stdout/stderr ve sayaçlar: yok; batch başlatılmadı.
- Kaynak kod değişikliği: yok.
- S3 nesne içerikleri indirilmedi; yalnızca prefix listesi ve Delta günlük nesne adları okundu.
