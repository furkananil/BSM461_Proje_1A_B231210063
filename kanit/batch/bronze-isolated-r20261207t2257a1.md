# Bronze→Batch izole sentetik deney — 2026-12-07

## Güvenlik sınırı
- Üretim Bronze `s3://islenmis/bronze_akis/satis/` başlangıç kontrolünde boştu; bu yola yazılmadı.
- Test girdisi: `s3://islenmis/_test/bronze-batch/r20261207t2257a1/bronze/fixture.jsonl` (JSONL, 5 kayıt; nesne metadata `test-data=true`; satırlarda `_test_data: true`; bir bozuk JSON satırı test prefix'i içinde).
- Test çıktısı: `s3://tablolar/_test/bronze-batch/r20261207t2257a1/{quarantine,silver,gold}`.
- Korunan hedefler tekrar kontrol edildi: `islenmis/karantina/satis` Delta sürümleri [0,1], `tablolar/satis/silver` [0,1], `tablolar/satis/gold` [0,1], `tablolar/_dogrulama` [0,1,2,3]. Başlangıç sürümleriyle aynı.
- Test hedeflerindeki üç Delta tablo da dört başarılı izole çalıştırma sonunda 0–3 sürümlerine sahip; son commit istatistikleri quarantine=2, silver=2, gold=2 satır.

## Değişiklik
`is/toplu_is.py` için `--bronze-path` ve daraltılmış `--output-prefix s3a://tablolar/_test/bronze-batch/<run-id>` eklendi. Argümanlar verilmezse üretim giriş/çıkış varsayılanları korunuyor. Test prefix biçimi doğrulanıyor. Kaynak, geçersiz, tekilleştirme öncesi geçerli, tekilleştirilmiş Silver, Gold grup ve Gold olay sayaçları yazdırılıyor; Silver/Gold `explain("formatted")` çıktısı terminale alınıyor. README'ye izole kullanım örneği eklendi.

## Komutlar ve zamanlar (Europe/Istanbul, +03:00)
Ön kontrol: `docker exec bsm461-spark /opt/spark/bin/spark-submit /kit/is/toplu_is.py --help` — yeni parametreler listelendi.

Fixture yazımı: 2026-12-07 23:05:53.0379938–23:05:53.6610559. Yükleme öncesi kaynak ve hedef test prefix'leri boştu.

Son iş çalıştırması:
```text
docker exec bsm461-spark /kit/bin/spark-submit /kit/is/toplu_is.py --input bronze --bronze-path s3a://islenmis/_test/bronze-batch/r20261207t2257a1/bronze/ --output-prefix s3a://tablolar/_test/bronze-batch/r20261207t2257a1
Başlangıç: 2026-12-07T23:05:53.6800462+03:00
Bitiş:     2026-12-07T23:06:19.3236473+03:00
Exit code: 0
```
Aynı komut ve aynı run-id ile önceki tekrarlar da exit code 0 döndürdü. Özellikle son iki ölçümlü koşu (23:04:16.8587194–23:04:41.8942017 ve 23:05:53.6800462–23:06:19.3236473) aynı sayaçları üretti. `Geçen süre` son çalıştırmada 18.3 s.

## Gerçek sonuç ve mutabakat
| Ölçüm | Sonuç |
|---|---:|
| Kaynak JSONL kayıtları | 5 |
| Geçersiz / karantina | 2 |
| Geçerli, tekilleştirme öncesi | 3 |
| Tekilleştirme ile elenen tekrar | 1 |
| Tekilleştirilmiş Silver olayları | 2 |
| Gold grupları | 2 |
| Gold `olay_sayisi` toplamı | 2 |
| Delta commit istatistiğinden okunan satır | quarantine 2, Silver 2, Gold 2 |

Mutabakat: `5 kaynak = 2 karantina + 3 geçerli (tekilleştirme öncesi)`; `3 geçerli = 2 Silver + 1 tekrar`; `2 Silver = Gold olay toplamı 2`. Gold'daki iki grup farklı ürünler içindir.

## Kanıt dosyaları
- `bronze-isolated-r20261207t2257a1-run1.stdout.log` ... `run4.stdout.log`: Spark'ın ham stdout'u; son log iki fiziksel `explain` planını ve sayaçları içerir.
- `bronze-isolated-r20261207t2257a1-run1.stderr.log` ... `run4.stderr.log`: ham stderr; boş.
- `bronze-isolated-r20261207t2257a1-explain.txt`: son koşudan ayrıştırılmış Silver ve Gold formatted planları.
- Spark UI ekranı 2026-12-07 tarihinde `http://localhost:4040/jobs/` üzerinde canlı uygulamadan yakalandı ve bu sohbette gösterildi. CUA görüntüsünü `kanit/batch/` içine dosya olarak dışa aktaramadığım için yerel PNG eksik kanıttır.

## Sınırlar
Fixture yalnızca beş sentetik satır içerir. Bu deney doğrulama, bozuk JSON karantinası, tekilleştirme, Delta yazımı ve aynı hedefe tekrarlı overwrite davranışını doğrular. Üretim hacmi, hız, ölçeklenebilirlik veya performansı göstermez; gerçek Bronze arşivi boş kaldı. Spark UI görüntüsü sohbette görülebiliyor ancak kanıt klasöründe PNG olarak yok.

Son salt-okunur kontrol: üretim Bronze `islenmis/bronze_akis/satis/` hâlâ 0 nesne; test fixture metadata `test-data=true` ve `run-id=r20261207t2257a1` olarak doğrulandı.
