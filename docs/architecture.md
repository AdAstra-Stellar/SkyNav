# Arsitektur SkyNav

Dokumen ini menerjemahkan rancangan proyek menjadi arsitektur implementasi bertahap. SkyNav adalah prototipe analitik untuk replay data historis dan eksperimen rute simulasi; sistem tidak menerima data penerbangan aktif dan tidak menghasilkan instruksi operasional.

## Prinsip rancangan

- **Batch terlebih dahulu.** Jalankan satu eksperimen berdasarkan dataset yang dipilih. Replay bertimestamp dapat ditambahkan tanpa broker pesan.
- **Hasil dapat direproduksi.** Simpan identitas dan versi data, model, konfigurasi, seed, serta versi kode untuk setiap eksperimen.
- **Pisahkan fakta, estimasi, dan kandidat.** Posisi sumber tidak ditimpa hasil pembersihan; estimasi dan keluaran optimizer disimpan sebagai hasil turunan.
- **Pembanding yang setara.** Semua metode memakai graf, biaya, skenario cuaca, dan batasan simulasi yang sama.
- **Ketidakpastian terlihat.** Nilai estimasi selalu disertai satuan, model/sumber, dan indikator kualitas; jangan menyajikannya sebagai pengukuran pasti.
- **Gagal secara eksplisit.** Data tidak valid, tipe pesawat tidak didukung, atau batasan yang tak dapat dipenuhi harus menghasilkan status/error yang terlihat—bukan rute pengganti diam-diam.

## Gambaran komponen

```mermaid
flowchart LR
  subgraph Inputs["Sumber masukan"]
    ADSB["adsb.lol live positions / ODbL archive"]
    WX["Open-Meteo forecast / Archive"]
    PERF["Profil performa pesawat"]
  end

  subgraph Producers["Collector dan perintah ingestion Python"]
    ADSBC["Collector area ADS-B (REST, 4 menit)"]
    WXC["Collector cuaca (30 menit)"]
    API["API clients"]
    PUB["Kafka producers"]
  end

  K["Redpanda / Kafka topics"]
  subgraph Consumers["Layanan internal"]
    WORKER["Consumer worker"]
    PROC["Pemrosesan lintasan dan pengayaan"]
    EST["Estimator fuel / CO2"]
    GRAPH["Pembentukan graf koridor"]
    OPT["Baseline dan optimizer"]
    SVC["Layanan eksperimen dan query"]
  end

  DB[("PostgreSQL / PostGIS")]
  UI["Streamlit dashboard"]

  ADSB --> ADSBC
  WX --> WXC
  ADSBC --> PUB
  WXC --> PUB
  ADSB --> API
  WX --> API
  API --> PUB
  PUB --> K
  K --> WORKER
  WORKER --> DB
  DB --> PROC
  PROC --> DB
  DB --> EST
  EST --> GRAPH
  GRAPH --> OPT
  OPT --> DB
  DB --> SVC
  SVC --> UI
```

Collector ADS-B memakai posisi live adsb.lol melalui REST dan memutar satu area Medan, Jakarta, Surabaya, Pontianak, Makassar, atau Jayapura setiap empat menit; ini polling berkuota, bukan push stream. Dengan satu request per siklus, permintaan tetap sekitar 360/hari dan di bawah batas publik 500 request/hari per IP tanpa kunci; kunci gratis adhoc dapat menaikkan batas menjadi 1.000/hari. Data dan API publik berlisensi ODbL 1.0. Beri atribusi provider dan, bila basis data turunan dipublikasikan, tawarkan database tersebut di bawah ODbL (share-alike). WebSocket `/1/aircraft-data-links` adalah stream ACARS/VDL2/HFDL, bukan posisi ADS-B, sehingga tidak dipakai untuk radar. Collector cuaca terpisah meminta sampel hourly forecast Open-Meteo untuk tujuh titik utama Indonesia tiap 30 menit. Kedua collector menerbitkan event JSON berversi ke Redpanda. Consumer worker terpisah menyimpan event ke PostGIS dan baru meng-commit offset setelah transaksi database berhasil. Insert memakai natural key dan `ON CONFLICT DO NOTHING`. `bootstrap` historis tetap tersedia lewat profile Compose, tetapi tidak berjalan otomatis. Redpanda disertakan untuk pengembangan lokal satu node, bukan konfigurasi produksi.

OpenSky snapshot API mensyaratkan OAuth2 client credentials. Snapshot pada waktu tertentu hanya tersedia untuk akun terautentikasi sampai satu jam ke belakang; akses anonim mengabaikan parameter waktu. Karenanya adapter memerlukan waktu eksplisit, menolak waktu yang lebih tua dari jendela tersebut, dan bukan pengganti dataset ADS-B historis jangka panjang. Open-Meteo Archive diakses tanpa API key untuk penggunaan non-komersial sesuai ketentuan provider; adapter meminta reanalisis ERA5 per jam dan merekam satuan serta titik grid respons.

## Kontrak API dan topic

| Provider | Endpoint | Parameter/output MVP | Batas penting |
|---|---|---|---|
| adsb.lol live | `GET https://api.adsb.lol/v2/point/{lat}/{lon}/{radius}` | Snapshot posisi per area; normalisasi ICAO24, callsign, tipe, waktu posisi, koordinat, altitude, speed, dan track. | 500 request/hari/IP tanpa key; kunci adhoc gratis 1.000/hari. Snapshot REST, bukan push posisi. API/data ODbL 1.0; atribusi dan share-alike untuk basis data turunan yang dipublikasikan. |
| OpenSky OAuth | `POST https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token` | `client_credentials`; token dipakai sebagai Bearer pada API data. | Simpan client ID/secret hanya di environment lokal/secret store. |
| OpenSky states | `GET https://opensky-network.org/api/states/all` | `time`, `lamin`, `lomin`, `lamax`, `lomax`; normalisasi ICAO24, timestamp posisi/snapshot, WGS84, altitude, velocity, heading, vertical rate, dan sumber posisi. | Membutuhkan autentikasi untuk waktu historis; hingga satu jam ke belakang; kuota/credit provider berlaku. |
| Open-Meteo Forecast | `GET https://api.open-meteo.com/v1/forecast` | Grid koordinat, data hourly model `best_match`, temperatur 2 m dan angin 100 m; waktu UTC dan wind speed m/s. | Prakiraan/model, bukan pengukuran pesawat; atribusi dan batas penggunaan provider berlaku. |
| Open-Meteo Archive | `GET https://archive-api.open-meteo.com/v1/archive` | Koordinat, tanggal, `models=era5`, temperatur 2 m, serta angin 100 m; waktu UTC dan wind speed m/s. | Reanalisis per jam, bukan cuaca live; ikuti lisensi/atribusi provider dan kuota penggunaan. |

Producer menerbitkan JSON dengan `schema_version: 1`; key Kafka deterministik untuk deduplikasi:

| Topic | Event | Key | Penyimpanan |
|---|---|---|---|
| `skynav.adsb.state.v1` | `adsb.state.v1`, berisi sumber, callsign/tipe bila tersedia, posisi dan waktunya. | `icao24:observed_at_unix` | `adsb_state`, konflik natural key diabaikan. |
| `skynav.weather.hourly.v1` | `weather.hourly.v1`, berisi model, waktu hourly, koordinat permintaan dan grid, serta variabel bersatuan. | `model:grid_latitude:grid_longitude:observed_at_unix` | `weather_sample`, konflik natural key diabaikan. |

Collector ADS-B menerapkan interval polling yang dapat dikonfigurasi, membaca `Retry-After` untuk respons 429, dan mencatat kegagalan jaringan. Collector cuaca berjalan terpisah dari ADS-B. CLI historis tetap memakai OpenSky/Open-Meteo Archive; bootstrap berprofil historical tidak berjalan pada `docker compose up` biasa.

## Batas tanggung jawab modul

| Modul | Tanggung jawab | Tidak bertanggung jawab |
|---|---|---|
| `ingestion` | Mengambil posisi adsb.lol, cuaca forecast Open-Meteo, atau data historis via CLI; memvalidasi respons dan menerbitkan event Kafka berversi. | Memperbaiki data tanpa jejak atau menjalankan optimizer. |
| `ingestion.worker` | Mengonsumsi topic ADS-B/cuaca, memvalidasi bentuk event, menulis transaksi PostGIS, lalu commit offset. | Mengambil data eksternal atau memproses poison message secara diam-diam. |
| `processing` | Mengurutkan dan memvalidasi titik lintasan, menandai gap/outlier, membentuk segmen, dan mengaitkan cuaca. | Mengarang titik yang hilang atau menyatakan interpolasi sebagai observasi. |
| `estimation` | Menghitung fuel/CO2 per segmen menggunakan profil dan asumsi eksplisit serta menghasilkan provenance/ketidakpastian. | Mengklaim fuel-flow aktual bila label pengukuran tidak tersedia. |
| `optimization` | Membentuk graf terbatas, menjalankan baseline/algoritma dengan biaya serta batasan yang sama, dan memvalidasi kandidat. | Menggunakan hasil sebagai flight plan atau rekomendasi penerbangan. |
| `db` / repository | Koneksi, transaksi, migrasi skema, dan query terparameterisasi yang digunakan layanan. | Menyimpan aturan bisnis eksperimen di dalam dashboard. |
| `dashboard.py` | Memilih hasil tersimpan dan memvisualisasikan perbandingan, kualitas data, serta asumsi. | Menjalankan ingestion/optimasi berat saat halaman dirender. |

Susunan paket yang dituju:

```text
src/skynav/
  domain/             # tipe dan aturan inti: track, segment, estimate, route
  ingestion/          # API clients, Kafka producers/consumer, validasi format
  processing/         # pembersihan, segmentasi, pengayaan cuaca
  estimation/         # interface estimator dan implementasi model
  optimization/       # graph, baseline, Physarum, SMA
  repositories/       # akses data PostgreSQL/PostGIS
  services/           # orkestrasi eksperimen dan query dashboard
  db_migrate.py       # migrasi idempoten skema MVP
  db.py
  dashboard.py
```

Ini adalah target bertahap, bukan kewajiban membuat semua direktori sekarang. Pertahankan modul yang sederhana sampai ada implementasi yang memerlukannya.

## Alur eksperimen

1. **Ambil API data.** Perintah CLI meminta snapshot OpenSky bertimestamp dan cuaca ERA5 historis untuk lokasi/periode yang diminta.
2. **Terbitkan event.** Producer menulis event JSON dengan `schema_version`, `event_type`, sumber, waktu, nilai, dan satuan ke topic ber-versi.
3. **Ingest secara idempoten.** Consumer memvalidasi event dan menulisnya dalam transaksi; offset commit dilakukan hanya sesudah seluruh batch Kafka berhasil disimpan.
4. **Validasi dan proses.** Periksa koordinat, timestamp, urutan, interval sampling, serta kelengkapan metadata. Buat segmen terproses sambil menyimpan flag kualitas dan asal data.
5. **Enrichment.** Kaitkan segmen dengan cuaca berdasarkan waktu/lokasi dan profil pesawat. Jika pencocokan tidak tersedia, tandai sebagai tidak diketahui.
6. **Hitung baseline estimasi.** Jalankan estimator versi tertentu terhadap lintasan aktual dan catat fuel/CO2 serta asumsi konversinya.
7. **Bentuk graf koridor.** Buat graf berarah lokal dari waypoint/sel yang telah ditentukan; validasi asal/tujuan, keterhubungan, dan batas koridor sebelum optimasi.
8. **Jalankan metode.** Untuk satu `experiment_run`, jalankan shortest-path dan algoritma bio-inspired dengan konfigurasi serta seed tersimpan. Kandidat gagal validasi tidak masuk hasil sukses.
9. **Simpan dan bandingkan.** Simpan status, metrik, kandidat, log ringkas, dan versi input. Dashboard hanya membaca data tersimpan.

Untuk replay, proses titik berdasarkan urutan timestamp dari dataset tetap. Replay hanya mengatur waktu penyajian data; hasil eksperimen tetap ditautkan pada dataset dan skenario aslinya.

## Kontrak domain dan optimasi

Gunakan tipe eksplisit (misalnya `dataclass`) untuk kontrak internal; adapter sumber bertanggung jawab atas konversi format. Kontrak minimum:

- `TrackPoint`: flight/dataset ID, timestamp UTC, lintang/bujur, altitude beserta referensi/satuan bila ada, sumber, dan flag kualitas.
- `TrackSegment`: titik awal/akhir, durasi, jarak, fase yang diketahui atau `unknown`, cuaca yang terpasang atau status missing.
- `EmissionEstimate`: fuel dan CO2 dengan satuan eksplisit, metode/versi model, asumsi, dan rentang/indikator ketidakpastian jika tersedia.
- `RouteEdge`: node asal/tujuan, fitur biaya per edge, serta flag batas simulasi.
- `RouteCandidate`: urutan node/edge, status validasi, total emisi/waktu/jarak/deviasi, dan metode pembuat.
- `ExperimentConfig`: dataset, penerbangan/koridor, cuaca, profil pesawat, bobot objektif, batasan, metode, parameter, dan seed.

Untuk optimizer, tetapkan antarmuka konseptual `optimize(graph, objective, constraints, seed) -> candidates`. Implementasi baseline dan metaheuristik mengembalikan bentuk kandidat yang sama. Fungsi biaya awal dapat berupa:

`J = w_e * E + w_t * T + w_d * D`

Gunakan satuan yang dinormalisasi atau bobot berdimensi yang terdokumentasi agar skala fuel, waktu, dan deviasi tidak membuat bobot tidak bermakna. Batasan keras (misalnya asal/tujuan dan koridor eksperimen) harus divalidasi terpisah; jangan hanya mengandalkan penalti lunak. Jika tidak ada solusi yang memenuhi batasan, laporkan `no_feasible_candidate`.

Mulai dengan Dijkstra/A* sebagai pembanding deterministik. Setelah metrik dan validasi graf stabil, tambahkan Physarum; tambahkan SMA sebagai eksperimen terpisah. Untuk setiap metode stokastik, jalankan beberapa seed dan laporkan distribusi hasil, bukan hanya run terbaik.

## Penyimpanan inti

Skema berikut adalah model logis untuk PostgreSQL/PostGIS; tipe dan indeks final ditentukan saat migrasi pertama dibuat.

| Entitas | Isi utama |
|---|---|
| `dataset` | Sumber, lisensi/atribusi, rentang waktu, checksum, metadata ingest, status validasi. |
| `flight` | Identitas internal, dataset asal, tipe pesawat bila diketahui, dan metadata non-sensitif yang diperlukan eksperimen. |
| `track_point` | Observasi historis dengan `timestamptz`, geometri `Point` ber-SRID 4326, altitude/satuan, sumber, dan quality flags. Indeks spasial dan `(flight_id, observed_at)`. |
| `weather_scenario` / `weather_sample` | Sumber/model, waktu, koordinat permintaan dan grid, variabel ERA5 beserta satuan. |
| `adsb_state` | Snapshot OpenSky, observed/snapshot timestamp, ICAO24, koordinat/geometri, altitude, kecepatan, heading, dan sumber posisi. Natural key `(icao24, observed_at)`. |
| `weather_sample` | Sampel Open-Meteo ERA5 per jam dengan natural key `(source, model, requested_latitude, requested_longitude, observed_at)`; koordinat grid hasil provider juga disimpan. |
| `aircraft_profile` | Tipe/model performa, versi, rentang dukungan, dan referensi sumber; jangan menyimpan nilai default yang tidak diketahui sebagai fakta. |
| `processed_segment` | Tautan ke titik asal, waktu, jarak, fase, cuaca/profil yang digunakan, flags, dan versi pipeline. |
| `experiment_run` | Config JSON tervalidasi, referensi dataset/skenario/model, metode, seed, versi kode, waktu mulai/selesai, dan status (`queued`, `running`, `succeeded`, `failed`, `no_feasible_candidate`). |
| `route_candidate` / `route_candidate_edge` | Metode dan urutan edge/node, hasil validasi, metrik total, serta metrik per segmen jika dibutuhkan untuk peta. |

Simpan satuan dalam nama/metadata kontrak dan gunakan UTC untuk waktu. Geometri tetap pada SRID 4326; lakukan perhitungan jarak dengan fungsi geodesik atau proyeksi yang sesuai, bukan menganggap derajat sebagai meter. Simpan konfigurasi eksperimen dan payload hasil yang diperlukan untuk audit; hindari menyalin payload sumber besar ke tabel metrik.

## Antarmuka dashboard dan eksekusi

- `services` menyediakan operasi seperti daftar dataset, daftar run, detail run, dan perbandingan kandidat; repository mengisolasi SQL.
- Dashboard memilih `experiment_run` yang sudah tersimpan. Eksekusi batch dipanggil melalui entry point/CLI terpisah, bukan otomatis dari rerun Streamlit.
- Query peta mengambil geometri yang sudah disederhanakan bila perlu; query tabel mengambil agregat/metrik dengan batas jumlah baris.
- Status database, tidak adanya hasil, run gagal, dan data yang belum lengkap ditampilkan berbeda. Jangan mengubah error menjadi grafik kosong yang tampak sukses.
- Variabel koneksi database hanya berasal dari environment. Kredensial development lokal tidak untuk deployment; jangan mencatat password atau data akses ke log.

Compose menjalankan `redpanda`, `db`, one-shot `migrate`, consumer `worker`, collector `adsb_collector` dan `weather_collector`, serta `dashboard`. `bootstrap` historis tersedia dengan profile `historical`. Broker hanya membuka listener lokal `19092` pada host; container internal terhubung ke `redpanda:9092`. Database dan broker menggunakan volume terpisah. Untuk deployment non-lokal, ganti broker development dengan cluster ber-auth/TLS, secret manager, dan kebijakan retensi topic yang sesuai.

## Verifikasi dan observabilitas

- **Unit:** validasi koordinat/waktu, pembentukan segmen, konversi satuan, estimator pada input terkontrol, dan aturan biaya.
- **Invarian optimizer:** titik asal/tujuan tetap, setiap edge ada pada graf, seluruh batasan keras terpenuhi, dan biaya kandidat dapat dihitung ulang.
- **Integrasi:** ingest fixture kecil, simpan/query PostGIS, lalu jalankan satu eksperimen end-to-end.
- **Reproduksibilitas:** config dan seed sama menghasilkan input yang sama; untuk metode stokastik, hasil run dan seed tetap tersimpan walau hasilnya berbeda antar-seed.
- **Kinerja MVP:** ukur durasi tiap tahap, jumlah titik/edge/evaluasi objektif, dan ukuran dataset sebelum mempertimbangkan streaming atau komputasi terdistribusi.
- **Log:** gunakan ID run dan dataset untuk korelasi; catat jumlah record dan alasan validasi tanpa membocorkan kredensial.

## Tahapan implementasi

1. Migrasi skema dan adapter API/Kafka tersedia; uji event melalui fixture/mock tanpa mengandalkan API eksternal.
2. Implementasikan pembersihan/segmentasi lintasan dan join weather-to-track.
3. Tetapkan satu profil pesawat yang didukung serta estimator fuel/CO2 dengan dokumentasi unit, asumsi, dan keterbatasan.
4. Bentuk graf koridor simulasi dan implementasikan shortest-path beserta validasi kandidat.
5. Persist eksperimen dan metrik; tampilkan lintasan aktual, kandidat, kualitas data, dan trade-off di dashboard.
6. Tambahkan Physarum dengan seed/config tercatat dan evaluasi multi-run terhadap baseline.
7. Tambahkan SMA dan cuaca multi-skenario setelah hasil tahap sebelumnya dapat direproduksi.
8. Pertimbangkan replay historis jangka panjang, retry/backoff sesuai kuota provider, atau multi-worker setelah kebutuhan serta pengukuran mendukungnya.

Setiap tahap harus menjaga batas penggunaan: data historis/simulasi, evaluasi lingkungan, dan tidak ada koneksi ke sistem navigasi atau kontrol penerbangan.
