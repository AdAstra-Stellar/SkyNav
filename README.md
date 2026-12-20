# SkyNav

Prototipe analitik untuk membandingkan estimasi emisi lintasan aktual dengan rute simulasi. Hasilnya bukan rekomendasi operasional, flight planning, atau sistem keselamatan penerbangan.

## Struktur awal

- `src/skynav/ingestion`: pemuatan atau replay data ADS-B dan cuaca.
- `src/skynav/processing`: pembersihan lintasan dan pengayaan data.
- `src/skynav/estimation`: estimasi fuel dan emisi.
- `src/skynav/optimization`: baseline rute, Physarum Solver, dan SMA.
- `src/skynav/dashboard.py`: dashboard Streamlit.
- `docker-compose.yml`: dashboard, PostgreSQL/PostGIS, Redpanda, migrasi skema, dan consumer worker.
- `Dockerfile`: image Python yang dipakai dashboard dan komponen Python berikutnya.

Data ingestion awal tersedia untuk snapshot ADS-B OpenSky dan reanalisis cuaca ERA5 Open-Meteo. Worker menyimpan event Kafka ke PostGIS; estimator emisi dan algoritma optimasi belum diimplementasikan.

Docker memasang dependensi dashboard dan ingestion dari `requirements.txt` serta `requirements-ingestion.txt`. Untuk menjalankan modul ingestion langsung di lingkungan Python lokal, pasang kedua file tersebut.

Rancangan implementasi bertahap, alur data, kontrak modul, dan model penyimpanan dijelaskan di [docs/architecture.md](docs/architecture.md).

## Menjalankan

1. Salin `.env.example` menjadi `.env` dan ubah `POSTGRES_PASSWORD`.
2. Buat OAuth API client di akun OpenSky, lalu isi `OPEN_SKY_CLIENT_ID` dan `OPEN_SKY_CLIENT_SECRET` di `.env`.
3. Jalankan `docker compose up --build -d`.
4. Buka dashboard di `http://localhost:8502`.

PostgreSQL tersedia di `localhost:5433` dan Kafka API Redpanda di `localhost:19092`. Di dalam Compose, aplikasi memakai `redpanda:9092`. Data disimpan pada volume Docker `postgres_data` dan `redpanda_data`.

Dashboard menyediakan peta interaktif dengan posisi pada snapshot ADS-B terbaru dan lokasi sampel cuaca ERA5. Gunakan filter **Wilayah Indonesia** di sidebar untuk memilih seluruh Indonesia, pulau-pulau, atau Jakarta. Peta membatasi titik dan metrik pada wilayah terpilih; arahkan kursor ke marker untuk melihat detailnya. Peta dasar memerlukan akses internet.

### Memuat data

OpenSky REST API memberikan snapshot bertimestamp hanya untuk pengguna terautentikasi dan maksimal satu jam ke belakang. Snapshot yang diminta harus berusia sekurangnya satu menit. Ini bukan API arsip penerbangan jangka panjang; akses historis juga tunduk pada kuota akun OpenSky. Untuk arsip lama, gunakan dataset berkas/provider historis yang lisensinya sesuai.

Contoh mengambil snapshot dalam bounding box Indonesia (perkiraan; waktu ISO-8601 dalam UTC):

```powershell
$snapshot = (Get-Date).ToUniversalTime().AddMinutes(-2).ToString("yyyy-MM-ddTHH:mm:ssZ")
docker compose run --rm worker python -m skynav.ingestion.cli opensky `
  --time $snapshot `
  --bbox -11.0 95.0 6.0 141.0
```

Bounding box di atas mencakup perkiraan wilayah Indonesia; cakupan yang luas dapat menghasilkan banyak data dan menggunakan kuota OpenSky. Sesuaikan batas koordinat jika ingin mengambil area yang lebih kecil.

Contoh mengambil cuaca historis ERA5 untuk Jakarta:

```powershell
docker compose run --rm worker python -m skynav.ingestion.cli weather `
  --latitude -6.2 --longitude 106.8 `
  --start-date 2026-12-10 --end-date 2026-12-10
```

Kedua perintah menerbitkan event ke Redpanda; service `worker` yang berjalan menyimpan event secara idempoten ke PostGIS. Open-Meteo Archive mengembalikan reanalisis titik per jam; nilai tersebut bukan observasi fuel atau kondisi spesifik pesawat.

Dashboard radar memakai posisi live adsb.lol untuk satu titik area Indonesia setiap siklus empat menit. Collector memutar Medan, Jakarta, Surabaya, Pontianak, Makassar, dan Jayapura sehingga tetap sekitar 360 request/hari dan berada di bawah batas publik 500 request/hari tanpa kunci. `ADSB_LOL_API_KEY` opsional dapat diisi dengan kunci gratis untuk meningkatkan kuota. API posisi memberikan snapshot REST, bukan push stream. Data adsb.lol memakai ODbL 1.0: dashboard memberi atribusi, dan basis data turunan yang dipublikasikan harus mengikuti share-alike. Detailnya ada di [API terms dan quota](https://www.adsb.lol/docs/open-data/api), [lisensi/use cases](https://www.adsb.lol/docs/open-data/use-cases), dan [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/).

Collector Open-Meteo berjalan sebagai service terpisah, mengambil sampel prakiraan per jam untuk tujuh titik utama Indonesia—Medan, Jakarta, Surabaya, Pontianak, Makassar, Denpasar, dan Jayapura—tiap 30 menit. Dashboard mencocokkan cuaca ke posisi pesawat terdekat dalam rentang waktu ±1 jam dan jarak 70 km; cuaca prakiraan bukan observasi pesawat. Tampilan radar mendukung filter seluruh Indonesia, pulau, dan kota, membaca database setiap 60 detik, serta menampilkan jejak posisi 15 menit terakhir. Collector ADS-B dapat diatur melalui `ADSB_POLL_SECONDS` (minimum 60 detik); jangan mengurangi interval tanpa memeriksa kuota provider. Untuk mengaktifkan impor cuaca historis/OpenSky satu kali, jalankan `docker compose --profile historical run --rm bootstrap` atau gunakan perintah CLI. Estimasi CO₂e per penerbangan tetap bertanda belum tersedia sampai model dan profil pesawat diberikan serta divalidasi.

Untuk menghentikan stack, jalankan `docker compose down`; data tetap tersimpan. `docker compose down -v` juga menghapus volume database dan Redpanda.
