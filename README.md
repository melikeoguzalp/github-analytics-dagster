# GitHub Stats - Dagster Data Pipeline

GitHub repo istatistiklerini toplayan, temizleyen, analiz eden ve CSV rapor olarak dışa aktaran bir [Dagster](https://dagster.io/) veri pipeline'i.

**Software-defined assets**, **configurable resources**, **asset checks**, **jobs**, **schedules** ve **unit testing** gibi temel Dagster konseptlerini uygulamalı olarak gosterir.

---

## Ne Yapar?

Pipeline, GitHub repolarinin istatistiklerini (star, fork, commit, issue sayilari) alir, temizler, her repo icin popülerlik skoru hesaplar ve sonuclari CSV rapor olarak kaydeder.

```
raw_repos  ──►  cleaned_repos  ──►  repo_metrics  ──►  save_report
 (veri alma)     (temizleme)        (metrik hesabi)     (rapor ciktisi)
```

| Asset | Grup | Ne Yapar |
|---|---|---|
| `raw_repos` | ingestion | 10 repo icin mock GitHub verisi uretir (stars, forks, commits, issues, language). Tekrarlanabilirlik icin seed kullanir. |
| `cleaned_repos` | transformation | Null satirlari atar, 0 star/0 commit olanlari filtreler, repo isimlerini kucuk harfe cevirir. |
| `repo_metrics` | transformation | `fork_ratio`, `issue_per_commit` ve agirlikli `popularity_score` hesaplar. Skorla siralar. |
| `save_report` | reporting | Sonuc DataFrame'ini `github_report.csv` dosyasina yazar. |

### Popülerlik Skoru Formülü

```
popularity_score = stars x 0.5 + forks x 0.3 + commits x 0.2
```

---

## Sifirdan Kurulum

### 1. Klasor olustur ve gir

```bash
mkdir github-dagster && cd github-dagster
```

### 2. Sanal ortam olustur ve aktif et

```bash
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate
```

### 3. Gerekli paketleri yükle

```bash
pip install dagster dagster-webserver pandas
```

### 4. Dagster projesi olustur

```bash
dagster project scaffold --name github_stats
cd github_stats
```

### 5. Projeyi editable modda kur

```bash
pip install -e ".[dev]"
```

### 6. Dagster'i baslat

```bash
dagster dev
```

Tarayicida [http://localhost:3000](http://localhost:3000) adresini ac.

---

## Proje Yapisi

```
github_stats/
├── pyproject.toml                  # Bagimliliklar ve Dagster yapilandirmasi
├── github_report.csv               # Pipeline ciktisi (son calistirmadan kalan)
├── github_stats/
│   ├── __init__.py                 # Paket tanimlayicisi
│   ├── assets.py                   # 4 software-defined asset
│   ├── checks.py                   # 6 asset check (veri kalitesi dogrulamasi)
│   ├── resources.py                # GitHubConfig yapilandirma resource'u
│   └── definitions.py              # Definitions: assets + job + schedule + checks
└── github_stats_tests/
    └── test_assets.py              # 16 pytest unit testi
```

---

## Kullanilan Dagster Kavramlari

### Software-Defined Assets

Her donusum adimi bir Dagster asset'i olarak tanimlanmistir. Her asset'in kendi grup adi, aciklamasi ve Dagster UI'da gorunen zengin metadata'si vardir (satir sayisi, onizleme tablosu, skor bilgileri vb.).

### ConfigurableResource

`GitHubConfig` (`resources.py` dosyasinda) pipeline davranisini yapilandirma uzerinden kontrol eder:

```python
class GitHubConfig(ConfigurableResource):
    use_mock: bool = True   # gercek API'ye gecis icin False yap
    mock_seed: int = 42     # tekrarlanabilir rastgele veri
    repo_count: int = 10    # islenen repo sayisi
    github_token: str = ""  # gercek API icin GitHub PAT
```

### Asset Checks

6 otomatik veri kalitesi kontrolu, her materialization sonrasinda calisir:

| Check | Asset | Ne Dogrular |
|---|---|---|
| `raw_repos_has_required_columns` | `raw_repos` | 6 beklenen sutun mevcut mu |
| `raw_repos_not_empty` | `raw_repos` | En az bir satir var mi |
| `cleaned_repos_no_nulls` | `cleaned_repos` | Temizleme sonrasi null hucre kalmadigini |
| `cleaned_repos_positive_values` | `cleaned_repos` | Tüm star > 0 ve commit > 0 |
| `repo_metrics_positive_scores` | `repo_metrics` | Negatif popülerlik skoru yok |
| `repo_metrics_sorted_descending` | `repo_metrics` | Cikti dogru siralanmis mi |

### Job ve Schedule

```python
# Tüm asset'leri calistiran job
daily_job = define_asset_job(name="daily_github_stats", selection="*")

# Her gün sabah 09:00'da tetiklenen schedule
daily_schedule = ScheduleDefinition(
    name="daily_github_schedule",
    job=daily_job,
    cron_schedule="0 9 * * *",
)
```

---

## Kullanim

### Dagster UI Üzerinden

`dagster dev` calistirdiktan sonra arayüzden:

- Tek tek asset'leri veya tüm pipeline'i materialize edebilirsin
- Her asset'in metadata'sini inceleyebilirsin (satir sayisi, onizleme, skorlar)
- Asset check sonuclarini gorebilirsin
- Günlük schedule'u acip kapatabilirsin

### CLI Üzerinden

```bash
dagster job execute -m github_stats.definitions -j daily_github_stats
```

### Testleri Calistirma

```bash
pytest github_stats_tests -v
```

---

## Cikti

Basarili bir calistirma sonrasinda `github_report.csv` su sekilde olusur:

| repo_name | stars | forks | commits | open_issues | language | fork_ratio | issue_per_commit | popularity_score |
|---|---|---|---|---|---|---|---|---|
| pytorch | 94850 | 18432 | 2105 | 312 | Python | 0.194 | 0.148 | 53509.0 |
| pandas | 92506 | 17401 | 1983 | 287 | Python | 0.188 | 0.145 | 51004.8 |
| django | 89696 | 15234 | 4123 | 198 | TypeScript | 0.170 | 0.048 | 50391.4 |
| react | 84810 | 3214 | 1765 | 445 | JavaScript | 0.038 | 0.252 | 43580.2 |
| numpy | 78236 | 8795 | 3842 | 105 | Python | 0.112 | 0.027 | 41903.1 |
| ... | ... | ... | ... | ... | ... | ... | ... | ... |

---

## Gercek GitHub API'ye Gecis

`GitHubConfig` resource'u kolay gecis icin tasarlanmistir:

1. `pyproject.toml`'a `PyGithub` bagimliligini ekle
2. `assets.py`'da `github_config.use_mock` degerini kontrol et — `False` ise `Github(github_config.github_token)` ile gercek veri cek
3. Dagster Definitions'da veya ortam degiskeniyle `use_mock=False` ayarla

---

## Bagimliliklar

| Paket | Amac |
|---|---|
| `dagster` | Veri pipeline orkestrasyonu |
| `dagster-cloud` | Dagster+ bulut deploy destegi |
| `pandas` | DataFrame islemleri |
| `dagster-webserver` *(dev)* | Dagster UI (yerel gelistirme) |
| `pytest` *(dev)* | Unit test |

Python `>=3.10,<3.15` gereklidir.
