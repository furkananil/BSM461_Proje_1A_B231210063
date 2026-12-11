# Dimension entegrasyonu — değişiklik öncesi baseline

- Zaman: 20261210T234745+0300 (yerel Europe/Istanbul)
- Repo: C:\Users\LENOVO\Desktop\baslangic_kiti\bsm461-proje-kit
- Dal: master
- Commit: fe84355110c21b308eb52b7c9decd3d27b8f93b3

## Başlangıç Git durumu

```
?? compose.isolated.yml
?? kanit/dogrulama/baslangic-envanteri-izole-r20261210a05e1-20261210T180539+0300.md
?? kanit/dogrulama/batch-uretici-incelemesi-plan-r20261210a05e1-20261210T225319+0300.md
?? kanit/dogrulama/batch-uretimi-r20261210a05e1-20261210T230049+0300.md
?? kanit/dogrulama/compose-isolated-r20261210a05e1-config-all-profiles.txt
?? kanit/dogrulama/compose-isolated-r20261210a05e1-config-default.txt
?? kanit/dogrulama/compose-isolated-r20261210a05e1-config.txt
?? kanit/dogrulama/compose-isolated-r20261210a05e1-isolation-check.txt
?? kanit/dogrulama/compose-isolated-r20261210a05e1-resolved.json
?? kanit/dogrulama/compose-isolated-r20261210a05e1-volumes.txt
?? kanit/dogrulama/dimension-join-backup-20261210T234745+0300/
?? kanit/dogrulama/dimension-join-gold-incelemesi-20261210T232835+0300.md
?? kanit/dogrulama/isolated-kafka-s3-inventory-r20261210a05e1.txt
?? kanit/dogrulama/isolated-kafka-s3-start-r20261210a05e1.txt
?? kanit/dogrulama/isolated-mongodb-elasticsearch-r20261210a05e1.txt
?? kanit/dogrulama/isolated-spark-tools-r20261210a05e1.txt
?? kanit/dogrulama/mongo-configdb-volume-transition-r20261210a05e1.txt
?? kanit/dogrulama/s3-bucket-bootstrap-r20261210a05e1-20261210T181510+0300.txt
?? kanit/dogrulama/s3-prebatch-live-r20261210a05e1-20261210T225835+0300.md
?? kanit/dogrulama/spark-batch-2m14d-r20261210a05e1-20261210T230643+0300.md
?? kanit/dogrulama/spark-batch-2m14d-r20261210a05e1-output-inventory.txt
```

## Başlangıç SHA256

```
C:\Users\LENOVO\Desktop\baslangic_kiti\bsm461-proje-kit\is\toplu_is.py 585A27D9A38BCACE001E15019178A9B126CE79BDB22DECF1DB8FED766A0BDA77
C:\Users\LENOVO\Desktop\baslangic_kiti\bsm461-proje-kit\README.md 4718146D0704B47AE0651A960833DF29D9EDC57B834F052C17AB22BFF19E88F3
C:\Users\LENOVO\Desktop\baslangic_kiti\bsm461-proje-kit\RAPOR_NOTLARI.md 70C01CED4AAE9A187BCD9B8B4DCB04779DBEAF355475B3A5478E850599D31B9F
```

## Veri/çıktı başlangıç durumu — salt okunur S3 denetimi

- İzole S3 endpoint: `http://s3:8333`; CSV nesneleri bucket `ham` altında.
- `boyut/satis/urunler.csv`: 13,873 bayt; ETag `92de8739974c2e92c703e01eacee52ef`; 500 satır; kolonlar `urun_id,kategori,marka,birim_maliyet`.
- `boyut/satis/magazalar.csv`: 303 bayt; ETag `da3e26af3cd701ef89fef8952c36871a`; 20 satır; kolonlar `magaza_id,sehir,metrekare`.
- `satis_baslangic_stok.csv`: 3,727 bayt; ETag `4bf8edd86244dc6a3b1bd90a837d827d`; 500 satır; kolonlar `urun_id,baslangic_stok`.
- Önceki deney `s3a://tablolar/_test/bronze-batch/r20261210-batch2m14d-a1/`: quarantine 16 nesne/158,475 bayt/version 0; Silver 114/37,680,980/version 0; Gold 114/2,103,172/version 0.
- Önceki Delta Gold şeması: `tarih date, magaza_id int, urun_id int, olay_sayisi long, satis_adedi long, iade_adedi long, stok_giris_adedi long, brut_satis_tutari double`.
- Önceki başarılı prefix yalnızca read-only kontrol edildi; bu işlemde hiçbir S3 nesnesi yazılmadı.

Önceki sürüm yedekleri: `C:\Users\LENOVO\Desktop\baslangic_kiti\bsm461-proje-kit\kanit\dogrulama\dimension-join-backup-20261210T234745+0300`
