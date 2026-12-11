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

## Aşama 1.6 — dimension ve stok hareketi modeli

Dimension modu `--with-dimensions` ile açıkça etkinleştirilir ve izole output prefix gerektirir. Boyut okuma şemaları CSV’de doğrulanan alanlarla sabitlenmiştir. Ürün (`urun_id`) ve mağaza (`magaza_id`) business key’leri join öncesinde null/duplicate kontrolünden geçer; duplicate key varsa işlem fail-fast olur.

Silver olayları iki LEFT JOIN ile boyutlandırılır. LEFT JOIN, fact kaydının dimension eksikliği nedeniyle düşmesini engeller. Null fact kimliği `missing_*`, boyutta bulunmayan null olmayan kimlik `unmatched_*` olarak ayrı sayılır. Join sonrası satır sayısı Silver sayısına eşitlenmeden çıktı üretilmez. `gold_satis_dim` mevcut Gold ölçülerini ve `kategori`, `marka`, `birim_maliyet`, `sehir`, `metrekare` alanlarını aynı `tarih + magaza_id + urun_id` grain’inde taşır. Ortak toplamlar mevcut Gold ile karşılaştırılır.

`gold_stok_hareketi` için olay sözleşmesi uygulanır: satış `-adet`, iade `+adet`, stok girişi `+adet`. Tablo gün/mağaza/ürün net hareketidir; kapanış bakiyesi değildir. `gold_stok_baslangic` `urun_id` grain’inde kalır. Kaynakta mağaza dağılımı ve snapshot tarihi olmadığı için mağazalara çoğaltma veya tarihli kapanış stoğu hesaplama yapılmaz.

Dimension modu önce bütün run-id prefix’inin mevcut olmadığını doğrular; mevcut prefix’te durur. Quarantine, Silver, Gold ve üç yeni tablo da `errorifexists` ile yazılır. Varsayılan, `--with-dimensions` verilmemiş batch modunda var olan output yolları ve overwrite davranışı korunur. Her deney farklı `_test/bronze-batch/<run-id>` kullanmalıdır.

Fixture doğrulaması: `tests/test_toplu_is_dimensions.py` Spark local DataFrame’leri kullanır; 13 test geçti. Kapsam: tam eşleşme, null ve bilinmeyen kimliklerin ayrı sayaçları, duplicate dimension key ile fail-fast, join satır sayısı/grup koruması, satış/iade/stok girişi işaretleri ve ürün-grain başlangıç stoğu. Bu sonuç yalnız fixture davranışını kanıtlar; gerçek 2 milyon kayıt batch ölçümü değildir. Gerçek batch sonucu, Delta sürümleri ve ölçümleri run-id’ye özgü `kanit/dogrulama/` raporuna ayrıca yazılacaktır.

## Aşama 1.6 ölçülen batch sonucu

Run `r20261211-dimension-efc22394`: 2,000,000 = 1,995,931 geçerli + 4,069 karantina; 4,105 duplicate çıkarıldı ve Silver 1,991,826 oldu. Join öncesi/sonrası Silver sayısı eşit (1,991,826); ürün ve mağaza eşleşmesi 1,991,826, eksik ve unknown key sayaçları sıfır. Base ve dimension Gold 123,623 grup/1,991,826 olay olup ortak metrik assert’leri geçti. Stok net hareketi +7,946,565; başlangıç stoku yalnız ürün grain’inde 500 satırdır, kapanış bakiyesi değildir. Spark işi 83.8 s, submit wall 92.896 s ölçüldü. Tek koşudan p99 veya sürdürülebilir throughput çıkarımı yapılmadı. Ayrıntılı metadata ve kanıt kanit/dogrulama/dimension-batch-r20261211-dimension-efc22394.md içindedir.
