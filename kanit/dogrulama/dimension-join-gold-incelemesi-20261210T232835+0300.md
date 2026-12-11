# Aşama 1.6 — Dimension Join ve Gold modelleme incelemesi

- Tarih/saat: 20261210T232835+03:00 (Europe/Istanbul)
- Kapsam: salt okunur pipeline, dokümantasyon ve izole S3 boyut/ham verisi incelemesi.
- Değişiklik: kod, konfigürasyon, veri ve önceki başarılı batch çıktısı değiştirilmedi; Spark işi çalıştırılmadı.
- CSV’ler yerel `ham/` klasöründe yoktu. İstenen nesneler izole S3 `ham` bucket’ından okundu; kimlik bilgileri rapora yazılmadı.

## 1. Doğrudan doğrulandı — CSV şemaları ve anahtarlar

Dosyaların şeması CSV değerlerinden çıkarıldı; CSV’lerde açık PK constraint veya tip tanımı yok. Aşağıdaki anahtarlar bu incelemede benzersiz oldukları gözlenen mantıksal/business key adaylarıdır.

| Dosya (izole S3) | Satır | Sütun ve gözlenen tip | Aday anahtar | Null/boş | Tekrar anahtar | Ek bulgu |
|---|---:|---|---|---:|---:|---|
| `ham/boyut/satis/urunler.csv` | 500 | `urun_id` integer; `kategori` string; `marka` string; `birim_maliyet` numeric/decimal | `urun_id` | 0 | 0 | ürün kimlikleri 1–500; maliyet 8,87–1.914,72; negatif maliyet yok |
| `ham/boyut/satis/magazalar.csv` | 20 | `magaza_id` integer; `sehir` string; `metrekare` integer | `magaza_id` | 0 | 0 | mağaza kimlikleri 1–20; metrekare 353–1.759 |
| `ham/satis_baslangic_stok.csv` | 500 | `urun_id` integer; `baslangic_stok` integer | `urun_id` | 0 | 0 | başlangıç stokları 40–199; negatif değer yok; `magaza_id` ve snapshot/effective date yok |

## 2. Doğrudan doğrulandı — olay anahtarları ve referans ilişkisi

- `is/toplu_is.py` içindeki `SATIS_SEMASI`: `olay_zamani` string olarak okunup timestamp’e çevriliyor; `siparis_id` string; `magaza_id` ve `urun_id` integer; `adet` integer; `birim_fiyat` double; `tur` string. `tarih`, olay zamanından türetiliyor.
- Kodun tekilleştirme imzası: `siparis_id`, `olay_zamani`, `magaza_id`, `urun_id`, `adet`, `birim_fiyat`, `tur`. Böylece boyut join anahtarları olay fact’inde `magaza_id` ve `urun_id` alanlarıdır.
- Kaynak `ham/satis/` JSONL’lerinin salt okunur taramasında 14 dosya/2.000.000 satır, 0 bozuk JSON, 500 farklı tamsayı ürün kimliği (1–500) ve 20 farklı tamsayı mağaza kimliği (1–20) bulundu. Bunların tamamı boyut key kümelerinde mevcut.
- Aynı taramada `urun_id` 696 satırda, `magaza_id` 628 satırda null/eksikti. Bu sayaçlar birbirleriyle örtüşebilir; toplanmamalıdır. Kodun şema/alan doğrulama kuralları bu tür satırları Silver’a geçirmeyip karantinaya yönlendirir. Null olmayan tamsayı referanslarda boyut eşleşme eksiği gözlenmedi.
- README boyut tablosu da ürün join anahtarını `urun_id`, mağaza join anahtarını `magaza_id` olarak tanımlar; ürün alanları kategori/marka/maliyet, mağaza alanları şehir/metrekaredir.

## 3. Doğrudan doğrulandı — mevcut Gold ve stok işleme

- Mevcut Gold greni `tarih + magaza_id + urun_id`.
- Ölçüler: `olay_sayisi`, `satis_adedi`, `iade_adedi`, `stok_giris_adedi`, `brut_satis_tutari`. `tur=satis` için adet ve brüt tutar; `tur=iade`/`stok_girisi` için adet ayrı toplanıyor.
- Gold’da mağaza/ürün kimlikleri vardır; açıklayıcı dimension alanları (`sehir`, `metrekare`, `kategori`, `marka`, `birim_maliyet`) yoktur. Mevcut raporlanan hesaplama ürün bazında gün ve mağaza kırılımı taşır, ancak maliyet/kategori/şehir açıklamasını içermez.
- Pipeline başlangıç stoku CSV’sini okumaz. Negatif/son stok hesabı veya kümülatif hareket yoktur; yalnızca olay türüne göre ayrı adet toplamları vardır. Dolayısıyla mevcut Gold bir envanter bakiyesi değildir.
- `satis_baslangic_stok.csv` yalnız ürün düzeyinde bir başlangıç sayısı içerir. Bunu mağaza başına doğrudan join etmek bir ürünün başlangıç stokunu her mağazada tekrar eder ve toplamı mağaza sayısı kadar şişirir. Başlangıç tarih/saatinin olmaması da tarih bazında kapanış bakiyesini belirsiz bırakır.
- Dimension CSV’lerinde geçerlilik tarihi/sürüm alanı yok; mevcut veri yalnızca statik/current snapshot olarak yorumlanabilir. Tarihsel kategori/marka/şehir değişimi desteklenmiyor.

## 4. Tasarım önerisi — join ve stok modeli

1. Dedup edilmiş Silver olaylarını fact kaynağı olarak kullan. `magaza_id` → `magazalar.magaza_id` ve `urun_id` → `urunler.urun_id` için **left join** uygula. Boyut anahtarları join’den önce null/tekrar kontrolünden geçmeli; tekrar varsa job fail-fast etmeli. Bu boyutlarla ilişki beklenen cardinality many-to-one, her fact satırı için en fazla bir dimension satırıdır.
2. Left join ile olayları koru. Boyut karşılığı olmayan fact satırını sessizce düşürme; sayaç/ayrı kalite çıktısı ile `unmatched_store` ve `unmatched_product` olarak raporla. Kullanılacak dimension key tekrarı join’i fan-out yapabileceğinden, join öncesi benzersizlik iddiasını doğrula ve join sonrası olay satır sayısının Silver ile aynı olduğunu assert et.
3. Mevcut Gold tablosuna yeni kolon/overwrite uygulama. Ayrı, yeni ve benzersiz `_test` run-id altında `gold_satis_dim` üret: greni `tarih + magaza_id + urun_id`; dimension alanları `kategori`, `marka`, `birim_maliyet`, `sehir`, `metrekare`; mevcut Gold metrikleri aynı kalır. İsteğe bağlı maliyet metriği eklenecekse formülü açık tanımla (ör. satış adedi × birim maliyet); iade maliyetinin iş kuralı ayrıca kararlaştırılmalı.
4. Stok hareketini ayrı `gold_stok_hareketi` tablosunda aynı gün/mağaza/ürün grain’inde modelle: satış `-adet`, iade `+adet`, stok girişi `+adet`; bunu mevcut Gold’daki üç adetten türet. Bu, kaynakta satır kaybetmeden hareketi verir fakat tek başına başlangıç/kapanış stok bakiyesi değildir.
5. `gold_stok_baslangic` benzeri ürün-grain snapshot tablosu başlangıç CSV’sini korur. Ürün düzeyinde kapanış bakiyesi ancak snapshot’ın etkin başlangıç tarihi ve olay döneminin kapsayıcılığı doğrulandıktan sonra hesaplanabilir. Mağaza bazında bakiye için ayrıca mağaza bazlı başlangıç stok dağılımı gerekir; var olan dosyadan türetilemez. Bu iki iş kuralı belirlenene kadar kapanış stok tablosu engelli tutulmalı.

## 5. Tasarım önerisi — kod, tablolar ve mevcut deneyin korunması

- Muhtemel kod: `is/toplu_is.py` içine boyut okuma/şema kontrolleri, left join, stok hareketi ve yeni test çıktı yolları. `araclar/uretici.py` değiştirilmemeli.
- Test: repoda mevcut bir `tests/`/pytest/unittest düzeni bulunamadı; yeni bir küçük test düzeni eklenmesi gerekir. Önerilen dosya `tests/test_toplu_is_dimensions.py` (fixture tabanlı) ve test çalıştırma talimatı README’ye eklenir.
- Dokümantasyon: `README.md` ve `RAPOR_NOTLARI.md` içine grain, join anahtarları, stok işaret kuralı, baseline zaman/mağaza sınırlamaları ve yeni çıktı yolları yazılır.
- Mevcut ortak `s3a://tablolar/satis/gold` ve önceki başarılı `r20261210-batch2m14d-a1` çıktısı değişmeden kalır. Yeni bir unique run-id oluşturulur; `gold_satis_dim`, `gold_stok_hareketi` ve `gold_stok_baslangic` gibi ek tablolar yalnızca o run-id altına yazılır. Önceki deneyin run-id’si yeniden kullanılmaz; mevcut kodun Delta `overwrite` davranışı nedeniyle aynı hedefe yeni submit mevcut deneme çıktısını değiştirebilir.
- Var olan Silver/Gold sayım mutabakatı regresyon baseline olarak korunur; yeni join’li çıktı ayrı doğrulanır. Her yeni deneyden önce tüm hedef prefix’lerin boş olduğu read-only kanıtlanır.

## 6. Tasarım önerisi — yazılması gereken doğrulama testleri

- CSV şema, satır, null/boş ve key uniqueness kontrolleri; tekrar eden dimension key fixture’ında job’ın join’den önce başarısız olması.
- Join öncesi/sonrası fact satır sayısının değişmemesi; bir event’in hiçbir koşulda çoğalmaması veya inner join nedeniyle düşmemesi.
- Referans bütünlüğü: eşleşen/unknown/null mağaza ve ürün sayıları ayrı; unknown fact’lerin korunması/kalite olarak sayılması. Null kimlikli kaynakların karantina davranışının değişmemesi.
- Mevcut Silver sayısı ile dimension-enriched fact satır sayısının eşitliği; agregasyon sonrası `sum(olay_sayisi)` değerinin Silver satır sayısına eşitliği; mevcut Gold metrikleriyle yeni Gold’un temel adet/tutarlarının eşitliği.
- Stok hareketi işaret fixture’ı: 1 satış (eksi), 1 iade ve 1 stok girişi (artı); başlangıç stoku dahil net hareket için beklenen değer. Baseline tarihi olmadan günlük closing balance üretilmemesi; mağaza boyutu olmadan başlangıç stokunun store-grain’e çoğaltılmaması.
- Aynı kaynakla ayrı boş run-id’lerde çalıştırılan test çıktılarının sayım ve aggregate bakımından eşitliği; önceki başarılı batch prefix’ine yazılmadığının kontrolü.

## 7. Uygulamaya geçiş ön koşulları

- Ürün/store dimension anahtarları benzersizliği job’da assert edilmesi.
- Başlangıç stokunun geçerlilik/snapshot tarihi ve kapsamının (ürün toplamı mı, mağaza bazlı mı) ürün sahibi/ödev tanımıyla netleştirilmesi.
- İade ve stok girişinin bakiye etkisi iş kuralının onaylanması.
- Yeni output directory isimlerinin ve test komutunun kodda yalnız `_test/bronze-batch/<new-run-id>` altında kalacak şekilde gözden geçirilmesi.
- Bu rapor analiz aşamasıdır; henüz kod veya veri değişikliği, Spark çalıştırması yapılmadı.

