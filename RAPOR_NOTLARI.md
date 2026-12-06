# BSM461 satış hattı — rapor ve mimari notları

## Üretim kipleri

**Rapor notu (kullanıcının son düzenlemesinden):** “Bir de raporda özellikle belirtmemiz gereken bir konu var: Toplu ve akış modları ayrı üretim çalıştırmalarıdır.”

Toplu (`--toplu`) ve akış kipleri, aynı anda çalışan iki kip olarak değil, birbirinden ayrı üretim çalıştırmaları olarak ele alınır. Sağlanan `araclar/uretici.py` değiştirilmemiştir; üretici tasarlanmamış veya kopyalanmamıştır. Toplu üretim çıktısı `s3://ham/satis/` konumundadır. Üreticinin toplu yeniden çalıştırması bu prefix altındaki eski nesneleri silebildiği için akış Bronze arşivi `s3://islenmis/bronze_akis/satis/` konumunda, Spark checkpoint'i ise `s3://islenmis/_checkpoint/satis/` konumunda ayrı tutulur.

## Batch hattı

`is/toplu_is.py`, zorunlu `--input` parametresiyle şu girişlerden birini seçer:

| Parametre | Girdi |
|---|---|
| `--input toplu` | `s3a://ham/satis/` |
| `--input bronze` | `s3a://islenmis/bronze_akis/satis/` |

İki kaynak da aynı açık satış JSON şemasıyla okunur. Zaman damgası, sipariş kimliği, mağaza/ürün kimlikleri, pozitif miktar ve fiyat, ayrıca olay türü (`satis`, `iade`, `stok_girisi`) doğrulanır. Bozuk JSON/tip veya alan doğrulama hataları `_dogrulama_hatalari` açıklaması ve kaynak dosya bilgisiyle `s3://islenmis/karantina/satis/` Delta tablosuna yazılır.

Geçerli satırlar `siparis_id`, olay zamanı ve satış olayının iş alanlarından oluşan imzayla tekilleştirilir. Bu, üreticinin aynı olayı ikinci kez yazdığı durumda birebir tekrarı kaldırır; imzaya payload eklenmesi sayaç kimliği farklı üretim çalıştırmalarında yeniden başlarsa farklı olayları yanlışlıkla birleştirmemeyi hedefler.

Her çalıştırma ortak hedefleri tam yeniden oluşturur:

- Silver: `s3://tablolar/satis/silver` — tarih bölümlü, doğrulanmış ve tekilleştirilmiş olaylar.
- Gold: `s3://tablolar/satis/gold` — gün, mağaza ve ürün başına olay, satış/iade/stok girişi miktarları ve brüt satış tutarı.

Dolayısıyla Bronze arşivini `--input bronze` ile seçmek, akış olaylarını aynı iş kurallarından geçirerek ortak Silver/Gold tablolarına yeniden işlemektir. Çıktılar kaynak başına ayrı tutulmaz. Bir çalıştırma bir kaynağın görünümünü ortak hedeflere yazar.

## Akış arşivi entegrasyon notu

Mimari hedefte Spark akışı Kafka olaylarını ham Bronze arşivine `s3://islenmis/bronze_akis/satis/` altında yazmalı; checkpoint `s3://islenmis/_checkpoint/satis/` altında ayrı kalmalıdır. Sağlanan mevcut `is/akis_iskelet.py --cikti s3` iskeleti ise pencere agregalarını `s3://islenmis/akis/satis/` altına yazar ve ham Bronze arşivi üretmez. Bu nedenle `--input bronze` için bu arşivin akış tarafında doldurulması gereklidir; mevcut batch uygulaması bu yolu okumaya hazırdır ancak arşiv yazımını gerçekleştirmez.

## Ölçüm ve doğrulama durumu

Bu uygulama adımında ölçülenler:

- `python -m py_compile is/toplu_is.py` başarılı oldu (çıkış kodu 0).
- `git diff --exit-code -- araclar/uretici.py` başarılı oldu (çıkış kodu 0); sağlanan üretici değişmedi.
- `docker compose ps`, Docker Desktop Linux motoruna bağlanamadı (`dockerDesktopLinuxEngine` pipe bulunamadı). Ayrıca yerel Python ortamında `pyspark` modülü kurulu değil.

Bu nedenle gerçek Spark işi, S3 okuma/yazma, Delta tabloları, satır sayıları, karantina miktarı, tekrarların kaldırılması ve çalışma süresi henüz ölçülmedi. Kodun tasarımından beklenen sonuçlar ölçülmüş sonuç gibi raporlanmamalıdır. Docker motoru çalışır durumdayken önce küçük sentetik bir JSONL girdisiyle doğrulama/tekilleştirme sayımları, ardından sağlanan üretici çıktısıyla batch çalıştırması alınmalıdır.
