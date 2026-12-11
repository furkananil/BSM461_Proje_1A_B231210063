# BSM461 Aşama 1.6 — Dimension join ve stok hareketi batch deneyi

- Run-id: `r20261211-dimension-efc22394`
- Tarih/saat: 2026-12-11, Europe/Istanbul.
- Compose: `-p bsm461-lab-r20261210a05e1 -f compose.isolated.yml`.
- Tek komut: `docker compose -p bsm461-lab-r20261210a05e1 -f compose.isolated.yml exec -T spark spark-submit is/toplu_is.py --input toplu --output-prefix s3a://tablolar/_test/bronze-batch/r20261211-dimension-efc22394 --with-dimensions`
- Exit code: 0; otomatik retry yapılmadı.

## Kod ve güvenlik değişiklikleri

- `is/toplu_is.py`: opt-in `--with-dimensions`; boş ve daha önce kullanılmamış `_test` run-id prefix’ini S3A üzerinden kontrol etme; mevcut prefix varsa fail-fast; boyut key null/duplicate kontrolleri; iki LEFT JOIN; `missing_*` ve `unmatched_*` sayaçları; join satır sayısı assert’i; yeni dimension satış Gold, stok hareketi ve ürün seviyesinde başlangıç stok tabloları. Dimension modu altı hedefte de `errorifexists` kullanır. Flag verilmeden mevcut overwrite davranışı korunur.
- `araclar/uretici.py` değiştirilmedi. Önceki başarılı `r20261210-batch2m14d-a1` run-id’si yeniden kullanılmadı.
- Değişiklik öncesi repo durumu/commit/hashes ve kaynak yedekleri [baseline kaydında](dimension-join-pre-change-20261210T234745+0300.md) tutuluyor.

## Fixture ve statik doğrulama

- `tests/test_toplu_is_dimensions.py`: 13/13 test geçti. Eşleşme, null ve unknown key ayrımı, ürün/mağaza duplicate key fail-fast, join cardinality, stok işaretleri ve başlangıç stoğunun ürün grain’inde kalması test edildi.
- Test logu: [fixture sonucu](dimension-fixture-tests-20261211T000325+0300.txt). Test Spark local DataFrame fixtures kullandı; gerçek S3’ye yazmadı. PySpark socket `ResourceWarning` mesajları görüldü, test başarısız olmadı.
- Syntax kontrolü: Python `ast.parse` ile pipeline ve test dosyaları başarılı; CLI `--help` başarılı ([kanıt](dimension-cli-help-20261211-r20261211-dimension-efc22394.txt)).
- `git diff --check` son kontrolde geçti. Yalnız whitespace düzeltmesi batch’ten sonra yapıldı; davranış kodu değişmedi.

## Preflight ve korunma kontrolleri

- Yeni çıktı prefix’i çalıştırmadan hemen önce 0 nesne/0 bayttı. Preflight ayrıntısı: [kaynak ve target metadata](dimension-prebatch-20261211T000444+0300.txt).
- Kaynak `ham/satis/`: 14 JSONL, 307,921,023 bayt. İş sonrası 14 nesnenin size/ETag değerleri preflight ile aynı.
- `urunler.csv`, `magazalar.csv`, `satis_baslangic_stok.csv` size/ETag değerleri iş sonrası değişmedi.
- Önceki başarılı batch’in quarantine/Silver/Gold kapsamındaki 244 nesnesinin key, size ve ETag karşılaştırması birebir eşleşti. Önceki run korunmuştur.
- Orijinal Compose/volume kullanılmadı veya değiştirilmedi. Yalnız zaten çalışan izole `spark`, `araclar`, healthy `s3` kullanıldı; producer, Kafka, MongoDB ve Elasticsearch başlatılmadı.

## Kaynak mutabakatı ve dimension join

| Ölçüm | Sonuç |
|---|---:|
| Kaynak satır | 2,000,000 |
| Geçerli, dedup öncesi | 1,995,931 |
| Karantina | 4,069 |
| Dedup ile kaldırılan | 4,105 |
| Silver | 1,991,826 |
| Silver join öncesi/sonrası | 1,991,826 / 1,991,826 |
| Ürün dimension eşleşmesi | 1,991,826 |
| Mağaza dimension eşleşmesi | 1,991,826 |
| Join’de null ürün/mağaza ID | 0 / 0 |
| Join’de unknown ürün/mağaza ID | 0 / 0 |
| Eski Gold grup/olay toplamı | 123,623 / 1,991,826 |
| Dimension Gold grup/olay toplamı | 123,623 / 1,991,826 |

`2,000,000 = 1,995,931 + 4,069` ve `1,991,826 = 1,995,931 - 4,105`. Kod ortak Gold ölçülerinde grup, olay, satış/iade/stok girişi toplamlarını eşit; brüt satış tutarını tolerans dahilinde eşit doğruladı ve `Gold metrikleri mutabakatı: OK` yazdı.


### Kaynak ham kimlik kalitesi (ayrı ölçüm)

Önceki read-only JSONL taramasında, bu batch’in pre/post ile aynı ETag’lere sahip kaynak nesnelerinde 696 satırda `urun_id`, 628 satırda `magaza_id` null/eksikti; kümeler örtüşebilir. Null olmayan tamsayı ID’lerin tamamı mevcut 500 ürün ve 20 mağaza key’ine eşleşti. Bu satırlar pipeline’ın alan doğrulaması nedeniyle Silver’a geçmez; Silver join sayaçlarının null/unknown için 0 çıkmasıyla çelişmez.
## Stok hareketi

- Satış: `-5,377,427` adet hareket.
- İade: `+238,548` adet hareket.
- Stok girişi: `+13,085,444` adet hareket.
- Net stok hareketi: `+7,946,565`.
- Başlangıç stoku: 500 satır, yalnız `urun_id` grain’inde. Mağaza dağılımı ve snapshot tarihi yok; mağazalara dağıtılmadı ve kapanış bakiyesi hesaplanmadı.

## Delta nesneleri ve ölçülen süre

| Tablo | Delta sürümü | Delta output rows | Nesne | Parquet | Toplam boyut |
|---|---:|---:|---:|---:|---:|
| quarantine | 0 | 4,069 | 16 | 14 | 158,478 bayt |
| silver | 0 | 1,991,826 | 114 | 112 | 37,680,983 bayt |
| gold | 0 | 123,623 | 114 | 112 | 2,103,175 bayt |
| gold_satis_dim | 0 | 123,623 | 114 | 112 | 2,996,619 bayt |
| gold_stok_hareketi | 0 | 123,623 | 58 | 56 | 649,865 bayt |
| gold_stok_baslangic | 0 | 500 | 3 | 1 | 4,770 bayt |

- Batch submit başlangıç: `2026-12-11T00:05:25.9385616+03:00`.
- Batch submit bitiş: `2026-12-11T00:06:58.8343483+03:00`.
- Submit wall time: `92.896 s`; kodun ölçtüğü Spark iş süresi: `83.8 s`.
- Spark loglarında Parquet `MemoryManager` 95% allocation uyarıları ve row group scaling mesajları var; iş başarılı tamamlandı. Bu tek makine/tek koşu ölçümüdür; sürdürülebilir throughput veya hedef SLA kanıtı değildir.
- p50/p95/p99 veya servis sorgu gecikmesi bu batch deneyinde ölçülmedi.

## Kanıt dosyaları

- Ham Spark stderr/stdout, explain planları ve exit/timestamp: [batch raw log](dimension-batch-r20261211-dimension-efc22394-raw.txt)
- Nesne key/size/ETag/LastModified, Delta log sürüm/commit/schema ve koruma karşılaştırmaları: [S3 output inventory](dimension-output-inventory-r20261211-dimension-efc22394.txt)
- Makinece okunabilir ölçümler: [measurements CSV](dimension-measurements-r20261211-dimension-efc22394.csv)
- Preflight: [dimension ve source metadata](dimension-prebatch-20261211T000444+0300.txt)
- Spark UI API, iş sırasında 4040 isteği zaman aşımına uğradı; iş sonrası host 14040 API’si erişilemedi. Bu nedenle UI ekran görüntüsü elde edilemedi: [UI probe](dimension-spark-ui-probe-20261211-r20261211-dimension-efc22394.txt).

