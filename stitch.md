# Analisis Pengaruh Graph Feature terhadap Akurasi Model Machine Learning Deteksi Anti-Money Laundering

Muhammad Rasyid Haunan (L0224007) · Gloria Dana Praisylia (L0224043) · Rafah Taqy Arrahman (L0224047)
Program Studi Sains Data — Universitas Sebelas Maret

---

# Latar Belakang

- Rule-based AML system tradisional punya false positive 90–95%
- Transaksi keuangan dapat direpresentasikan sebagai graf: rekening = node, transaksi = edge
- Graph analytics (PageRank, in/out-degree) berpotensi menangkap pola pencucian uang yang tak terlihat pada analisis transaksi individual
- Fokus penelitian: menguji pengaruh graph feature terhadap performa model klasifikasi AML

---

# Rumusan Masalah

1. Bagaimana perbandingan performa 4 algoritma (LR, RF, XGBoost, LightGBM) dengan tambahan graph feature?
2. Bagaimana pengaruh masing-masing kelompok graph feature terhadap performa model?
3. Algoritma mana yang terbaik berdasarkan Precision, Recall, F1, PR-AUC, dan Top-K?
4. Bagaimana model terbaik diintegrasikan ke dashboard?

---

# Dataset

- IBM Synthetic AML Dataset — varian **HI-Small_Trans.csv**
- Total: 5.078.345 baris, 5.177 transaksi laundering (0,1019%)
- Rasio imbalance ekstrem: **2589 : 1**
- Eksperimen utama menggunakan 2.000.000 baris pertama secara kronologis

---

# Alur Penelitian (CRISP-DM)

1. Business Understanding
2. Data Understanding (EDA)
3. Data Preparation (cleaning, graph structuring, feature engineering)
4. Modeling (feature ablation + algorithm comparison)
5. Evaluation
6. Deployment (dashboard)

---

# Graph Feature Engineering

- **Raw transaction features** — amount, currency, payment format, waktu
- **Historical graph features** — n_sent/received sebelumnya, fan-in/fan-out score
- **Rolling temporal graph features** — burst transaksi 1h/24h
- **Centrality & motif-proxy** — in/out-degree, cycle-proxy score
- **Snapshot PageRank/community**
- **Node2Vec embeddings** (16 dimensi, split-safe — dilatih hanya pada graf data latih)

---

# Handling Imbalanced Data

- **Chronological split** — cegah data leakage, simulasikan scoring prospektif
- **Train-only negative undersampling** — neg:pos = 100:1 di data latih
- **Class weighting** — biaya kesalahan klasifikasi lebih besar pada kelas minoritas
- Data validasi & uji **tidak** di-resample → distribusi asli tetap terjaga

---

# Desain Eksperimen

| Exp | Feature Set | Model | Tujuan |
|---|---|---|---|
| E1 | Raw only | LightGBM | Baseline |
| E2–E4 | Historical → Rolling → Advanced Graph | LightGBM | Ablasi fitur graf |
| E5 | Snapshot PageRank/Community | LightGBM | Uji fitur posisi node |
| E6 | Best non-node2vec graph | 4 algoritma | Bandingkan algoritma |
| E7 | Advanced Graph + Node2Vec | LightGBM | Model final |

---

# Hasil Ablasi Fitur (Test PR-AUC)

- Raw baseline: **0.0424**
- Historical graph: 0.0735
- Historical + Rolling + Advanced: **0.0950**
- + Snapshot PageRank/Community: 0.0863 (turun, tidak dipilih)
- **+ Split-safe Node2Vec: 0.1177 (terbaik)**

→ Graph feature terbukti konsisten meningkatkan performa dibanding raw feature saja

---

# Perbandingan 4 Algoritma (Validation PR-AUC)

| Model | Val PR-AUC | Test PR-AUC | Alert Count |
|---|---|---|---|
| **LightGBM** | **0.0358** | 0.0810 | 2.179 |
| XGBoost | 0.0324 | 0.0533 | 5.324 |
| Random Forest | 0.0240 | 0.0427 | 10.085 |
| Logistic Regression | 0.0064 | 0.1333 | 64.592 |

- Model dipilih berdasarkan **validation PR-AUC**, bukan test PR-AUC
- LR punya recall tinggi tapi alert volume tidak layak secara operasional

---

# Model Final: LightGBM + Node2Vec

- Fitur: raw + historical + rolling + centrality/motif + node2vec (145 fitur)
- **Test PR-AUC: 0.1177**
- F1-score: 0.1812 | Precision: 0.1233 | Recall: 0.3418

---

# Evaluasi Threshold

| Threshold | Precision | Recall | Alert Count |
|---|---|---|---|
| 0,50 (default) | 0,1233 | 0,3418 | 2.522 |
| 0,98 (tuned) | 0,1877 | 0,1209 | 586 |

- Trade-off precision vs recall
- Dashboard menyediakan threshold slider agar analis dapat menyesuaikan

---

# Evaluasi Top-K

| K | Precision@K |
|---|---|
| 50 | 0,380 |
| 100 | 0,320 |
| 500 | 0,196 |
| 1000 | 0,161 |

- Precision@100 = 0,320 → dari 100 transaksi skor tertinggi, 32 terbukti laundering
- Lebih relevan secara operasional dibanding accuracy

---

# Kesimpulan

1. Graph feature terbukti meningkatkan performa deteksi AML dibanding raw feature (PR-AUC 0,042 → 0,118)
2. LightGBM adalah algoritma paling seimbang untuk kasus imbalanced AML
3. Split-safe Node2Vec embedding memberi kontribusi terbesar
4. Model diposisikan sebagai **sistem prioritisasi**, bukan pengambil keputusan otomatis

---

# Keterbatasan & Saran

- Eksperimen hanya memakai 2 juta baris pertama (kronologis) → berpotensi bias periode
- Perbandingan 4 algoritma perlu di-rerun pada feature set advanced yang konsisten
- Precision model masih rendah (~12%) → perlu kalibrasi & fitur tambahan
- Saran: uji pada data LI-Small sebagai true hold-out, eksplorasi GNN

---

# Terima Kasih

Diskusi & Pertanyaan