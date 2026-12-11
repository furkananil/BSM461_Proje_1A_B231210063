# -*- coding: utf-8 -*-
"""Kibana panosunu (Vega-Lite panelleri + dashboard) saved-object NDJSON olarak üretir.
  python analiz/pano/pano_olustur.py            -> analiz/pano/satis_pano.ndjson
İçe aktarma: araclar/pano_kur.py (CSV'leri ES'e yükler, NDJSON'u Kibana'ya aktarır).
"""
import json, os, sys

ETIKET = os.environ.get("PANO_ETIKET", "ana")
VL = "https://vega.github.io/schema/vega-lite/v5.json"
ET = {"term": {"etiket.keyword": ETIKET}}
MAVI, TURUNCU, KIRMIZI, GRI = "#2f6db5", "#e07b28", "#c8372d", "#9aa3ad"
CFG = {"view": {"stroke": None}, "axis": {"labelFontSize": 11, "titleFontSize": 11, "grid": True, "gridOpacity": 0.4},
       "legend": {"labelFontSize": 11, "titleFontSize": 11}}


def es(index, body, prop):
    return {"url": {"index": index, "body": body}, "format": {"property": prop}}


def duz(*alanlar):
    return [{"calculate": f"datum._source.{a}", "as": a} for a in alanlar]


def spec(govde, baslik=None):
    s = {"$schema": VL, "autosize": {"type": "fit", "contains": "padding"}, "config": CFG}
    if baslik:
        s["title"] = {"text": baslik["text"], "subtitle": baslik.get("sub", ""), "anchor": "start", "fontSize": 13, "subtitleFontSize": 11, "subtitleColor": "#6b7280"}
    s.update(govde)
    return s


def kpi(data, alan, etiket, bicim, transform=None, renk="#1f2937"):
    v = {"data": data, "width": 220, "height": 70,
         "layer": [{"mark": {"type": "text", "fontSize": 30, "fontWeight": "bold", "color": renk, "dy": -8},
                    "encoding": {"text": {"field": alan, "type": "quantitative", "format": bicim}}},
                   {"mark": {"type": "text", "fontSize": 12, "color": "#6b7280", "dy": 24},
                    "encoding": {"text": {"value": etiket}}}]}
    if transform:
        v["transform"] = transform
    return v


PANELLER = []

# P0 başlık (markdown)
PANELLER.append(("satis-p0", "Pano açıklaması", "markdown", (
    "## Gerçek zamanlı satış ve stok panosu — grup B231210063\n"
    f"**Üst şerit (canlı):** Spark Structured Streaming işinin (`akis_satis.py`, etiket `{ETIKET}`) her 10 sn'de güncellediği "
    "`satis-stok-anlik` ve `satis-ciro-saatlik` indeksleri. Kritik eşik: anlık stok < 20.  \n"
    "**Alt şerit (geçmiş):** toplu hattın 14 günlük Silver/Gold sonuçları (2.987.980 olay, 27 Kasım – 10 Aralık), `satis-gecmis-*` indeksleri."), (0, 0, 48, 5)))

# P1 KPI'lar: her gösterge ayrı panel (Kibana, hconcat içindeki ayrı veri kaynaklarını işleyemiyor)
kq = {"bool": {"filter": [ET]}}


def kpi_panel(oid, baslik, data, alan, etiket, transform=None, renk="#1f2937", x=0):
    govde = {"data": data, "layer": [
        {"mark": {"type": "text", "fontSize": 34, "fontWeight": "bold", "color": renk, "dy": -10},
         "encoding": {"text": {"field": alan, "type": "quantitative", "format": ",.0f"}}},
        {"mark": {"type": "text", "fontSize": 13, "color": "#6b7280", "dy": 22}, "encoding": {"text": {"value": etiket}}}]}
    if transform:
        govde["transform"] = transform
    PANELLER.append((oid, baslik, "vega", spec(govde), (x, 5, 12, 6)))


kpi_panel("satis-p1", "Kritik ürün sayısı",
          es("satis-stok-anlik", {"size": 0, "query": kq, "aggs": {"k": {"terms": {"field": "kritik"}}}}, "aggregations.k.buckets"),
          "doc_count", "kritik eşiğin altındaki ürün", [{"filter": "datum.key_as_string == 'true'"}], KIRMIZI, 0)
kpi_panel("satis-p1b", "Akıştaki toplam ciro",
          es("satis-ciro-saatlik", {"size": 0, "query": kq, "aggs": {"e": {"terms": {"field": "etiket.keyword"}, "aggs": {"c": {"sum": {"field": "ciro"}}}}}}, "aggregations.e.buckets"),
          "c.value", "akıştaki toplam satış cirosu (TL)", x=12)
kpi_panel("satis-p1c", "İşlenen olay",
          es("satis-ciro-saatlik", {"size": 0, "query": kq, "aggs": {"e": {"terms": {"field": "etiket.keyword"}, "aggs": {"n": {"sum": {"field": "olay_sayisi"}}}}}}, "aggregations.e.buckets"),
          "n.value", "işlenen tekil olay", x=24)
kpi_panel("satis-p1d", "En düşük stok",
          es("satis-stok-anlik", {"size": 0, "query": kq, "aggs": {"e": {"terms": {"field": "etiket.keyword"}, "aggs": {"s": {"min": {"field": "anlik_stok"}}}}}}, "aggregations.e.buckets"),
          "s.value", "en düşük anlık stok (adet)", x=36)

# P2 mağaza başına canlı ciro
PANELLER.append(("satis-p2", "Mağaza başına canlı ciro", "vega", spec({
    "data": es("satis-ciro-saatlik", {"size": 0, "query": kq, "aggs": {"m": {"terms": {"field": "magaza_id", "size": 20}, "aggs": {"c": {"sum": {"field": "ciro"}}}}}}, "aggregations.m.buckets"),
    "transform": [{"calculate": "datum.c.value / 1e6", "as": "ciro_m"}, {"calculate": "'' + datum.key", "as": "magaza"}],
    "mark": {"type": "bar", "color": MAVI, "cornerRadiusEnd": 2},
    "encoding": {"x": {"field": "magaza", "type": "nominal", "sort": "-y", "title": "Mağaza", "axis": {"labelAngle": 0}},
                 "y": {"field": "ciro_m", "type": "quantitative", "title": "Ciro (milyon TL)"},
                 "tooltip": [{"field": "magaza", "title": "Mağaza"}, {"field": "c.value", "title": "Ciro (TL)", "format": ",.0f"}, {"field": "doc_count", "title": "Saatlik pencere"}]}},
    {"text": "Mağaza başına satış cirosu (canlı)", "sub": "Akış hattının saatlik pencerelerinin toplamı"}), (0, 12, 24, 15)))

# P3 en düşük stoklu 15 ürün
PANELLER.append(("satis-p3", "En düşük stoklu ürünler", "vega", spec({
    "data": es("satis-stok-anlik", {"size": 15, "query": kq, "sort": [{"anlik_stok": "asc"}], "_source": ["urun_id", "anlik_stok", "kritik", "baslangic_stok"]}, "hits.hits"),
    "transform": duz("urun_id", "anlik_stok", "kritik", "baslangic_stok") + [{"calculate": "'Ürün ' + datum.urun_id", "as": "urun"}, {"calculate": "datum.kritik ? 'Kritik (< 20)' : 'Normal'", "as": "durum"}],
    "layer": [{"mark": {"type": "bar", "cornerRadiusEnd": 2},
               "encoding": {"y": {"field": "urun", "type": "nominal", "sort": {"field": "anlik_stok", "op": "min", "order": "ascending"}, "title": None},
                            "x": {"field": "anlik_stok", "type": "quantitative", "title": "Anlık stok (adet)"},
                            "color": {"field": "durum", "type": "nominal", "scale": {"domain": ["Kritik (< 20)", "Normal"], "range": [KIRMIZI, MAVI]}, "legend": {"title": None, "orient": "bottom"}},
                            "tooltip": [{"field": "urun"}, {"field": "anlik_stok", "title": "Anlık stok"}, {"field": "baslangic_stok", "title": "Başlangıç stoku"}]}},
              {"mark": {"type": "rule", "color": "#374151", "strokeDash": [4, 3]}, "encoding": {"x": {"datum": 20}}}]},
    {"text": "En düşük stoklu 15 ürün", "sub": "Kesikli çizgi: kritik eşik 20 adet"}), (24, 12, 24, 15)))

# P4 akışta en çok satılan
PANELLER.append(("satis-p4", "Akışta en çok satılan ürünler", "vega", spec({
    "data": es("satis-stok-anlik", {"size": 10, "query": kq, "sort": [{"net_hareket": "asc"}], "_source": ["urun_id", "net_hareket", "anlik_stok"]}, "hits.hits"),
    "transform": duz("urun_id", "net_hareket", "anlik_stok") + [{"calculate": "-datum.net_hareket", "as": "net_cikis"}, {"calculate": "'Ürün ' + datum.urun_id", "as": "urun"}],
    "mark": {"type": "bar", "color": TURUNCU, "cornerRadiusEnd": 2},
    "encoding": {"y": {"field": "urun", "type": "nominal", "sort": "-x", "title": None},
                 "x": {"field": "net_cikis", "type": "quantitative", "title": "Net stok çıkışı (satış − iade − giriş, adet)"},
                 "tooltip": [{"field": "urun"}, {"field": "net_cikis", "title": "Net çıkış"}, {"field": "anlik_stok", "title": "Anlık stok"}]}},
    {"text": "Akışta stoğu en hızlı eriyen 10 ürün", "sub": "Net çıkış = satış − iade − stok girişi; sık stok girişi alan ürünler (ör. ürün 1) burada öne çıkmaz"}), (0, 27, 48, 13)))

# P5 geçmiş: günlük ciro
PANELLER.append(("satis-p5", "Günlük ciro (14 gün)", "vega", spec({
    "data": es("satis-gecmis-gunluk", {"size": 0, "query": {"match_all": {}}, "aggs": {"g": {"date_histogram": {"field": "gun", "calendar_interval": "1d"}, "aggs": {"c": {"sum": {"field": "ciro"}}}}}}, "aggregations.g.buckets"),
    "transform": [{"calculate": "datum.c.value / 1e6", "as": "ciro_m"}, {"calculate": "day(datum.key) == 5 || day(datum.key) == 6", "as": "hafta_sonu"}],
    "layer": [{"mark": {"type": "line", "color": MAVI, "point": False}, "encoding": {"x": {"field": "key", "type": "temporal", "title": None, "axis": {"format": "%d.%m", "tickCount": 14}}, "y": {"field": "ciro_m", "type": "quantitative", "title": "Ciro (milyon TL)", "scale": {"zero": False}}}},
              {"mark": {"type": "point", "filled": True, "size": 60},
               "encoding": {"x": {"field": "key", "type": "temporal"}, "y": {"field": "ciro_m", "type": "quantitative"},
                            "color": {"field": "hafta_sonu", "type": "nominal", "scale": {"domain": [True, False], "range": [TURUNCU, MAVI]}, "legend": {"title": None, "orient": "bottom", "labelExpr": "datum.label == 'true' ? 'Cuma / Cumartesi' : 'Diğer günler'"}},
                            "tooltip": [{"field": "key", "type": "temporal", "title": "Gün", "format": "%d.%m.%Y %A"}, {"field": "c.value", "title": "Ciro (TL)", "format": ",.0f"}]}}]},
    {"text": "Günlük satış cirosu — geçmiş 14 gün", "sub": "Toplu hat (Gold); turuncu noktalar Cuma ve Cumartesi"}), (0, 40, 24, 15)))

# P6 geçmiş: gün × saat ısı haritası
PANELLER.append(("satis-p6", "Gün x saat ciro", "vega", spec({
    "data": es("satis-gecmis-saat", {"size": 500, "query": {"match_all": {}}}, "hits.hits"),
    "transform": duz("gun_adi", "gun_sira", "saat", "ciro") + [{"calculate": "datum.ciro / 1e6", "as": "ciro_m"}],
    "mark": {"type": "rect"},
    "encoding": {"x": {"field": "saat", "type": "ordinal", "title": "Saat (Türkiye)", "axis": {"labelAngle": 0}},
                 "y": {"field": "gun_adi", "type": "ordinal", "sort": {"field": "gun_sira", "op": "min"}, "title": None},
                 "color": {"field": "ciro_m", "type": "quantitative", "scale": {"scheme": "blues"}, "legend": {"title": "milyon TL"}},
                 "tooltip": [{"field": "gun_adi", "title": "Gün"}, {"field": "saat", "title": "Saat"}, {"field": "ciro", "title": "Ciro (TL)", "format": ",.0f"}]}},
    {"text": "Ciro yoğunluğu: gün × saat", "sub": "Tepe her gün 18–20 arası, en yoğun Cuma 19:00"}), (24, 40, 24, 15)))

# P7 geçmiş: kategori
PANELLER.append(("satis-p7", "Kategori ciro ve iade", "vega", spec({
    "data": es("satis-gecmis-kategori", {"size": 50, "query": {"match_all": {}}}, "hits.hits"),
    "transform": duz("kategori", "ciro", "iade_orani_yuzde", "satis_adedi", "iade_adedi") + [{"calculate": "datum.ciro / 1e6", "as": "ciro_m"}, {"calculate": "format(datum.iade_orani_yuzde, '.2f') + ' % iade'", "as": "etiket"}],
    "encoding": {"y": {"field": "kategori", "type": "nominal", "sort": {"field": "ciro_m", "op": "sum", "order": "descending"}, "title": None}},
    "layer": [{"mark": {"type": "bar", "color": MAVI, "cornerRadiusEnd": 2},
               "encoding": {"x": {"field": "ciro_m", "type": "quantitative", "title": "Ciro (milyon TL)"},
                            "tooltip": [{"field": "kategori"}, {"field": "ciro", "title": "Ciro (TL)", "format": ",.0f"}, {"field": "satis_adedi", "title": "Satış adedi", "format": ","}, {"field": "iade_adedi", "title": "İade adedi", "format": ","}, {"field": "iade_orani_yuzde", "title": "İade oranı (%)"}]}},
              {"mark": {"type": "text", "align": "left", "dx": 4, "fontSize": 10, "color": "#374151"},
               "encoding": {"x": {"field": "ciro_m", "type": "quantitative"}, "text": {"field": "etiket"}}}]},
    {"text": "Kategori cirosu ve iade oranı — 14 gün", "sub": "İade oranı tüm kategorilerde %4,38–4,49"}), (0, 55, 24, 15)))

# P8 geçmiş: mağaza m² verimi
PANELLER.append(("satis-p8", "Mağaza m2 verimi", "vega", spec({
    "data": es("satis-gecmis-magaza", {"size": 50, "query": {"match_all": {}}}, "hits.hits"),
    "transform": duz("magaza_id", "sehir", "metrekare", "ciro", "m2_basina_ciro") + [{"calculate": "datum.m2_basina_ciro / 1e3", "as": "m2_bin"}, {"calculate": "'' + datum.magaza_id", "as": "magaza"}],
    "mark": {"type": "bar", "cornerRadiusEnd": 2},
    "encoding": {"x": {"field": "magaza", "type": "nominal", "sort": "-y", "title": "Mağaza", "axis": {"labelAngle": 0}},
                 "y": {"field": "m2_bin", "type": "quantitative", "title": "m² başına ciro (bin TL)"},
                 "color": {"field": "sehir", "type": "nominal", "legend": {"title": None, "orient": "right"}},
                 "tooltip": [{"field": "magaza", "title": "Mağaza"}, {"field": "sehir"}, {"field": "metrekare", "title": "m²"}, {"field": "ciro", "title": "Ciro (TL)", "format": ",.0f"}, {"field": "m2_basina_ciro", "title": "m² başına (TL)", "format": ",.0f"}]}},
    {"text": "Mağaza verimi: m² başına ciro — 14 gün", "sub": "En büyük mağaza 11 (1.759 m²) en az verimlilerden; en verimli 14 (353 m², 856 bin TL/m²)"}), (24, 55, 24, 15)))


def ndjson():
    satirlar, paneller, refs = [], [], []
    for i, (oid, baslik, tur, govde, (x, y, w, h)) in enumerate(PANELLER):
        if tur == "markdown":
            vis = {"title": baslik, "type": "markdown", "aggs": [], "params": {"fontSize": 12, "openLinksInNewTab": False, "markdown": govde}}
        else:
            vis = {"title": baslik, "type": "vega", "aggs": [], "params": {"spec": json.dumps(govde, ensure_ascii=False, indent=1)}}
        satirlar.append({"id": oid, "type": "visualization", "references": [],
                         "attributes": {"title": baslik, "visState": json.dumps(vis, ensure_ascii=False), "uiStateJSON": "{}", "description": "", "version": 1,
                                        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}},
                         "migrationVersion": {"visualization": "7.17.3"}, "coreMigrationVersion": "7.17.3"})
        pid = f"p{i}"
        paneller.append({"version": "7.17.3", "type": "visualization", "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pid}, "panelIndex": pid,
                         "embeddableConfig": {"enhancements": {}, "hidePanelTitles": True}, "panelRefName": f"panel_{pid}"})
        refs.append({"name": f"{pid}:panel_{pid}", "type": "visualization", "id": oid})
    satirlar.append({"id": "satis-pano", "type": "dashboard", "references": refs,
                     "attributes": {"title": "Satış ve Stok Panosu (B231210063)", "description": "Şablon 2 — canlı akış + 14 günlük geçmiş",
                                    "panelsJSON": json.dumps(paneller, ensure_ascii=False),
                                    "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
                                    "version": 1, "timeRestore": False,
                                    "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}},
                     "migrationVersion": {"dashboard": "7.17.3"}, "coreMigrationVersion": "7.17.3"})
    return "\n".join(json.dumps(s, ensure_ascii=False) for s in satirlar) + "\n"


if __name__ == "__main__":
    hedef = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "satis_pano.ndjson")
    open(hedef, "w", encoding="utf-8").write(ndjson())
    print(f"{len(PANELLER)} panel + 1 dashboard -> {hedef}")
