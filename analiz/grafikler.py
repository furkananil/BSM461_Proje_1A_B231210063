# -*- coding: utf-8 -*-
"""Z10 — iki toplu sorunun grafikleri. Girdi: analiz/veri/*.csv (is/olcum_toplu.py üretir).
  docker compose exec araclar bash -c "pip install -q matplotlib && python analiz/grafikler.py"
Çıktı: analiz/grafikler/*.png
"""
import os, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

KOK = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.abspath(__file__))
V, G = os.path.join(KOK, "veri"), os.path.join(KOK, "grafikler")
os.makedirs(G, exist_ok=True)
plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False})
MAVI, TURUNCU, GRI = "#2f6db5", "#e07b28", "#9aa3ad"

# Grafik 1 — T1: kategori bazında ciro ve iade oranı
k = pd.read_csv(os.path.join(V, "t1_kategori.csv")).sort_values("ciro")
fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4), sharey=True)
a1.barh(k["kategori"], k["ciro"] / 1e6, color=MAVI)
a1.set_xlabel("Ciro (milyon TL)"); a1.set_title("Kategori cirosu (14 gün)")
a2.barh(k["kategori"], k["iade_orani_yuzde"], color=TURUNCU)
a2.set_xlabel("İade oranı (%) = iade adedi / satış adedi"); a2.set_title("Kategori iade oranı")
a2.set_xlim(4.2, 4.55)
for y, v in enumerate(k["iade_orani_yuzde"]):
    a2.text(v + 0.003, y, f"{v:.2f}", va="center", fontsize=8)
fig.tight_layout(); fig.savefig(os.path.join(G, "g1_kategori_ciro_iade.png"), dpi=150); plt.close(fig)

# Grafik 2 — T1 destek: ürün yoğunluğu (çarpık anahtar)
u = pd.read_csv(os.path.join(V, "t1_en_cok_satan_urun.csv"))
fig, ax = plt.subplots(figsize=(8, 3.6))
ax.bar(u["urun_id"].astype(str), u["satis_adedi"] / 1e3, color=[TURUNCU] + [MAVI] * (len(u) - 1))
ax.set_xlabel("Ürün kimliği (en çok satan 15)"); ax.set_ylabel("Satış adedi (bin)")
ax.set_title("En çok satan ürünler — ürün 1 tek başına öne çıkıyor")
fig.tight_layout(); fig.savefig(os.path.join(G, "g2_en_cok_satan_urun.png"), dpi=150); plt.close(fig)

# Grafik 3 — T2: mağaza cirosu ve m² başına ciro
m = pd.read_csv(os.path.join(V, "t2_magaza.csv")).sort_values("ciro", ascending=False)
fig, ax = plt.subplots(figsize=(10, 4))
ax.bar(m["magaza_id"].astype(str), m["ciro"] / 1e6, color=MAVI, label="Ciro (milyon TL)")
ax.set_xlabel("Mağaza kimliği"); ax.set_ylabel("Ciro (milyon TL)")
ax2 = ax.twinx(); ax2.plot(m["magaza_id"].astype(str), m["m2_basina_ciro"] / 1e3, "o-", color=TURUNCU, label="m² başına ciro (bin TL)")
ax2.set_ylabel("m² başına ciro (bin TL)"); ax2.set_ylim(0, m["m2_basina_ciro"].max() / 1e3 * 1.2)
ax.set_title("Mağaza karşılaştırması (14 gün): toplam ciro ↔ m² verimi")
h1, l1 = ax.get_legend_handles_labels(); h2, l2 = ax2.get_legend_handles_labels()
ax.legend(h1 + h2, l1 + l2, loc="upper right", frameon=False)
fig.tight_layout(); fig.savefig(os.path.join(G, "g3_magaza_ciro.png"), dpi=150); plt.close(fig)

# Grafik 4 — T2 destek: TR saati × haftanın günü ciro ısı haritası
s = pd.read_csv(os.path.join(V, "t2_saat_gun_deseni.csv"))
gun_ad = {1: "Paz", 2: "Pzt", 3: "Sal", 4: "Çar", 5: "Per", 6: "Cum", 7: "Cmt"}
p = s.pivot(index="haftanin_gunu", columns="saat", values="ciro").reindex([2, 3, 4, 5, 6, 7, 1]) / 1e6
fig, ax = plt.subplots(figsize=(10, 3.6))
im = ax.imshow(p.values, aspect="auto", cmap="Blues")
ax.set_xticks(range(len(p.columns)), p.columns); ax.set_yticks(range(len(p.index)), [gun_ad[i] for i in p.index])
ax.set_xlabel("Saat (Türkiye)"); ax.set_title("Satış cirosu: gün × saat (milyon TL, 14 günün toplamı)")
fig.colorbar(im, ax=ax, label="milyon TL")
fig.tight_layout(); fig.savefig(os.path.join(G, "g4_saat_gun_isi.png"), dpi=150); plt.close(fig)
print("grafikler:", sorted(os.listdir(G)))
