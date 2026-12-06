# Kanıt envanteri — 2026-12-06

Durumlar: **Kurtarıldı** = önceki ChatGPT konuşmasındaki açık kullanıcı bildirimi veya repo içindeki mevcut kaynak; **Yeni yakalandı** = bu envanter sırasında gerçekten yeniden çalıştırılıp dosyaya alınmış; **Eksik** = teslim edilebilir dosya yok; **Bekliyor** = kullanıcı isteği gereği çalıştırılmayan deney.

Repo taraması: Envanter öncesinde `kanit/` klasörü yoktu; bu nedenle mevcut kanıt dosyası bulunmadı. Uygulama deposundaki kaynaklar değiştirilmedi. Aşağıdaki yeni klasör ve dosyalar eklendi.

## Altyapı doğrulaması

- [x] `senaryo.txt` — **Yeni yakalandı**. `python araclar/senaryo.py --grup B231210063 --sablon satis` yerel, salt okunur çalıştırıldı.
- [ ] `ortam.png` — **Eksik**. Ekran görüntüsü uydurulmadı. Tam doğrulama çıktısının ekran görüntüsü yönergede ortam kanıtı olarak isteniyor.
- [ ] `dogrulama/dogrula-tam.txt` — **Eksik**. `dogrula.sh --tam` için mevcut tam stdout/stderr kaydı bulunmadı.
- [ ] `dogrulama/dogrula.py.txt` — **Eksik**. Önceki konuşmada test sonuçları raporlanmış olsa da bu depoda ham komut çıktısı yok.
- [ ] `dogrulama/spark-dogrulama.txt` — **Eksik**. Önceki konuşmada Spark sonucu raporlanmış olsa da ham çıktı dosyası yok.
- Altyapı ölçüm satırı `olcumler.csv` içinde **konuşmadan kurtarıldı**; ham terminal kaydı olarak sunulmamıştır.
- `dogrula.sh --tam` şu anda çalıştırılmadı: mevcut Docker API erişimi başarısız ve `is/dogrula_spark.py`, `s3://tablolar/_dogrulama` Delta hedefini `overwrite` ile yazar. Önceden var olduğu bildirilen doğrulama verisini korumak için yeniden çalıştırma güvenli değil.

## Streaming Bronze

- [x] 10 olayın Bronze arşivine yazıldığı — **Kurtarıldı (kullanıcı bildirimi)**.
- [x] Ham bayt/metin alanlarının korunduğu ve Kafka partition+offset çiftlerinin benzersiz olduğu — **Kurtarıldı (kullanıcı bildirimi)**.
- [x] İkinci checkpoint çalıştırmasında arşiv sayısının 10 kaldığı — **Kurtarıldı (kullanıcı bildirimi)**.
- [ ] `streaming/bronze-test.txt` — **Eksik**. Ham konsol çıktısı depoda yok; konuşma özeti komut günlüğü gibi kopyalanmadı.
- [ ] `streaming/checkpoint-test.txt` — **Eksik**. Ham tekrar çalıştırma çıktısı yok.
- [ ] `spark-ui-bronze.png` — **Eksik**. Gerçek Spark UI oturumu yok; ekran görüntüsü oluşturulmadı.
- Bronze testi Silver/Gold tablolarına dokunmamış olarak raporlanmış. Bu envanter sırasında streaming testi tekrarlanmadı.

## Batch — iki adet 2.000.000 olay koşusu

- `batch/kullanici-bildirimi-kurtarilan.txt` — **Kurtarıldı**. Yalnızca önceki kullanıcı mesajında açıkça raporlanan sonuçların transkripsiyonu; ham Spark stdout/stderr değildir.
- İlk ve ikinci çalışma süreleri (41,5 sn ve 49,5 sn), satır sayıları ve Delta sürümü bilgileri `olcumler.csv` içine kaydedildi; kaynak alanında kullanıcı mesajı gösterildi.
- [ ] İlk koşunun ham komut çıktısı — **Eksik**.
- [ ] İkinci koşunun ham komut çıktısı — **Eksik**.
- [ ] `explain-*.txt` — **Eksik**. Bu iki koşu için fiziksel plan çıktısı mevcut değil; kaynak dosyada çalıştırılmış bir `explain()` çıktısı kaydı da yok.
- [ ] `spark-ui-batch-*.png` — **Eksik**. Gerçek oturum ekran görüntüsü bulunamadı.
- Batch işi ortak Silver/Gold/karantina hedeflerini `overwrite` ettiğinden tekrar çalıştırılmadı.

## Z11 — kırılma deneyi

- Tam tanım `Proje-Odevi (7).pdf`, Adım 14 (PDF s. 15–16; Z11 tablosu s. 20) içinden incelendi ve `kirilma-deneyi/deney-plani.txt` içine kaynak gösterilerek kaydedildi.
- İstenen: en az üç kırılma noktası; en az bir gerçek deney; her deneyde gözlenen belirti, nasıl fark edildiği ve gerçek sistemde alınacak önlem; kanıt `kanit/kirilma-deneyi.*` içinde.
- [ ] `kirilma-deneyi.*` günlük/ekran görüntüsü — **Bekliyor**. Z11 bu aşamada çalıştırılmadı; mevcut Docker API bağlantısı yok. Hiçbir servis durdurulmadı.

## Eğitmenin istediği dosya adları — son durum

| İstenen | Durum | Konum / not |
|---|---|---|
| `ortam.png` | Eksik | Altyapı kanıtı |
| `senaryo.txt` | Yeni yakalandı | `kanit/senaryo.txt` |
| `spark-ui-*.png` | Eksik | Bronze ve batch UI görüntüleri |
| `explain-*.txt` | Eksik | Spark fiziksel plan çıktıları |
| `olcumler.csv` | Oluşturuldu | Ölçülen/kurtarılan değerler; ölçülmeyenler boş |
| `dogrula.sh --tam` tam çıktısı | Eksik | Güvenli biçimde yeniden alınmadı |
| `senaryo.py` çıktısı | Yeni yakalandı | `kanit/senaryo.txt` |
| Z11 `kirilma-deneyi.*` kanıtı | Bekliyor | Deney tanımı/plânı kayıtlı, deney çalıştırılmadı |

Daha sonraki ölçüm adımlarında her komutun stdout/stderr çıktısı doğrudan dosyaya alınmalı; Spark UI ve explain çıktıları yalnızca canlı çalıştırmadan elde edildiklerinde eklenmelidir.
