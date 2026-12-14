# UAS Analisis Big Data: Pipeline Hadoop dan Spark dengan Docker

Analisis pola penggunaan layanan bike share Cyclistic (member vs casual) tahun 2020
menggunakan HDFS, YARN/MapReduce, dan Apache Spark yang berjalan di Docker Compose.

**Kelompok:** [8] | **Kelas:** [D]
**Anggota:** [Sania Luthfiani Nabila(23031554015)], [Awalia Ainur Ramadhan (23031554043)], [Arina Tri Yuni Wahyuning Tyas (23031554203)]

## 1. Pertanyaan Bisnis
1. Bagaimana pola penggunaan sepeda berdasarkan hari dan jam antara member dan casual?
2. Pada hari dan jam berapa penggunaan layanan mencapai jumlah tertinggi?
3. Jenis sepeda dan stasiun mana yang paling banyak digunakan oleh masing-masing kelompok?

## 2. Dataset
- **Nama:** Cyclistic Bike Share (data Divvy Chicago, Motivate International Inc.)
- **Sumber:** https://www.kaggle.com/datasets/yoaquingarcaluna/cyclistic-bike-share
- **Ukuran:** 3.541.683 baris, 13 kolom, 620,23 MB (berkas tahun 2020)

> Berkas CSV **tidak disertakan di repositori** karena ukurannya besar.
> Unduh dari tautan Kaggle di atas, lalu simpan sebagai `data/cyclistic_tripdata_2020.csv`.

## 3. Arsitektur
```
CSV (data/) -> HDFS -> MapReduce (YARN) -> Spark (DataFrame + SQL) -> Parquet di HDFS -> Visualisasi
```
Komponen (semua di Docker): NameNode, DataNode, ResourceManager, NodeManager,
Spark Master, Spark Worker.

## 4. Struktur Folder
```
.
├── docker-compose.yml     # definisi semua service
├── hadoop.env             # konfigurasi Hadoop
├── data/                  # dataset mentah (tidak di-commit)
├── mapreduce/             # mapper dan reducer
├── spark/                 # skrip PySpark
├── hasil_cleaning.txt     # log hasil pembersihan data
├── hasil_spark.txt        # log hasil analisis Spark
├── hasil_visualisasi/     # grafik hasil analisis
└── eksplorasi data.ipynb  # eksplorasi awal data
```

## 5. Prasyarat
- Docker Desktop (Windows/macOS) atau Docker Engine + Compose (Linux)
- RAM minimal 8 GB (alokasikan minimal 6 GB ke Docker), disk kosong 20 GB
- Koneksi internet saat pertama kali (mengunduh image)

## 6. Cara Menjalankan
Jalankan semua perintah dari folder proyek ini.

**1. Jalankan klaster**
```
docker compose up -d
docker compose ps
```
Semua container harus berstatus `running`. Tunggu sekitar 30 detik.

**2. Cek antarmuka web**
| Layanan | Alamat |
|---|---|
| HDFS NameNode | http://localhost:9870 (Live Nodes = 1) |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master | http://localhost:8080 |

**3. Masukkan data ke HDFS**
```
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
docker compose exec namenode hdfs dfs -put /data/cyclistic_tripdata_2020.csv /user/hadoop/raw/
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

**4. Jalankan job MapReduce** [sesuaikan dengan skripmu]
```
[perintah hadoop streaming atau yarn jar kamu]
```

**5. Jalankan job Spark** [sesuaikan nama skrip dan path]
```
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g /opt/[folder-skrip]/[nama_skrip].py
```

**6. Lihat hasil**
```
docker compose exec namenode hdfs dfs -ls /user/hadoop/output
```
Hasil visualisasi ada di folder `hasil_visualisasi/`.

**7. Hentikan klaster**
```
docker compose stop     # data HDFS tetap ada
docker compose down     # PERINGATAN: data HDFS ikut terhapus
```
Setelah `docker compose down`, ulangi langkah 3 dan seterusnya.

## 7. Hasil Utama
[Ringkas 3-5 temuan utama dan jawaban tiap pertanyaan bisnis. Tambahkan gambar jika perlu.]

## 8. Kendala Umum
| Masalah | Solusi |
|---|---|
| Live Nodes bernilai 0 | Cek `docker compose logs datanode`, tunggu 1 menit |
| `Permission denied` saat Spark menulis ke HDFS | Pastikan `HADOOP_USER_NAME: hadoop` ada di service Spark |
| `port is already allocated` | Ubah port sisi kiri di `docker-compose.yml` |
| Container berhenti sendiri | Naikkan memori Docker minimal 6 GB |