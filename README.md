# UAS Analisis Big Data: Pipeline Hadoop dan Spark dengan Docker

Analisis pola penggunaan layanan bike share Cyclistic (member vs casual) tahun 2020 menggunakan HDFS, YARN/MapReduce, dan Apache Spark yang berjalan di Docker Compose.

**Kelompok:** 8 | **Kelas:** D  
**Anggota:** Sania Luthfiani Nabila (23031554015), Awalia Ainur Ramadhan (23031554043), Arina Tri Yuni Wahyuning Tiyas (23031554203)

## 1. Pertanyaan Bisnis
1. Bagaimana pola penggunaan sepeda berdasarkan hari dan jam antara member dan casual?
2. Pada hari dan jam berapa penggunaan layanan mencapai jumlah tertinggi?
3. Jenis sepeda dan stasiun mana yang paling banyak digunakan oleh masing-masing kelompok?

## 2. Dataset
- **Nama:** Cyclistic Bike Share (data Divvy Chicago, Motivate International Inc.)
- **Sumber:** https://www.kaggle.com/datasets/yoaquingarcaluna/cyclistic-bike-share
- **Lisensi:** Divvy Data License Agreement (https://divvybikes.com/data-license-agreement)
- **Tanggal unduh:** 30 November 2026
- **Ukuran:** 3.541.683 baris, 13 kolom, 620,23 MB (berkas tahun 2020)

> Berkas CSV **tidak disertakan di repositori** karena ukurannya besar.  
> Unduh dari tautan Kaggle di atas, lalu simpan sebagai `data/cyclistic_tripdata_2020.csv`.

## 3. Arsitektur
```text
CSV (data/) -> HDFS -> MapReduce (YARN) -> Spark (DataFrame + SQL) -> Parquet di HDFS -> Visualisasi
