```markdown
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

```

Komponen (semua di Docker): NameNode, DataNode, ResourceManager, NodeManager, Spark Master, Spark Worker.

## 4. Struktur Folder

```text
.
├── docker-compose.yaml    # definisi semua service (6 container)
├── hadoop.env             # konfigurasi Hadoop
├── config/                # konfigurasi tambahan klaster
├── data/                  # dataset mentah (tidak di-commit)
├── mapreduce/             # mapper.py dan reducer.py
├── spark/                 # skrip PySpark (cleaning, validasi, dan EDA)
├── jobs/                  # skrip pekerjaan pemrosesan batch
├── output/                # hasil keluaran pemrosesan
├── hasil_cleaning.txt     # log hasil pembersihan data
├── hasil_spark.txt        # log hasil analisis Spark
├── hasil_visualisasi/     # grafik hasil analisis (Gambar 6.1 - 6.6)
└── eksplorasi data.ipynb  # eksplorasi awal data

```

## 5. Prasyarat

* Docker Desktop (Windows/macOS) atau Docker Engine + Compose (Linux)
* RAM minimal 8 GB (alokasikan minimal 6 GB ke Docker), disk kosong 20 GB
* Koneksi internet saat pertama kali (mengunduh image)

## 6. Cara Menjalankan

Jalankan semua perintah dari folder proyek ini.

**1. Jalankan klaster**

```bash
docker compose up -d
docker compose ps

```

Semua container harus berstatus `Up` / `running`. Tunggu sekitar 30 detik.

**2. Cek antarmuka web**

| Layanan | Alamat |
| --- | --- |
| HDFS NameNode | http://localhost:9870 (Live Nodes = 1) |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master | http://localhost:8080 |
| Spark Worker | http://localhost:8081 |

**3. Masukkan data ke HDFS**

```bash
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/cyclistic/raw /user/hadoop/cyclistic/clean /user/hadoop/cyclistic/processed /user/hadoop/cyclistic/output
docker compose exec namenode hdfs dfs -put /data/cyclistic_tripdata_2020.csv /user/hadoop/cyclistic/raw/
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/cyclistic/raw

```

**4. Jalankan job MapReduce (Hadoop Streaming)**

```bash
docker compose cp mapreduce/mapper.py namenode:/tmp/mapper.py
docker compose cp mapreduce/reducer.py namenode:/tmp/reducer.py
docker compose exec namenode chmod +x /tmp/mapper.py /tmp/reducer.py
docker compose exec namenode bash -c 'STREAMING_JAR=$(find /opt/hadoop* -name "hadoop-streaming*.jar" | head -n 1) && hadoop jar $STREAMING_JAR -D mapreduce.job.reduces=1 -files /tmp/mapper.py,/tmp/reducer.py -mapper "python3 mapper.py" -reducer "python3 reducer.py" -input /user/hadoop/cyclistic/raw/cyclistic_tripdata_2020.csv -output /user/hadoop/cyclistic/output/mapreduce_member_casual'

```

**5. Jalankan job Spark (Data Cleaning & EDA)**

```bash
docker compose cp spark/ spark-master:/opt/spark-apps/
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g /opt/spark-apps/process_cyclistic.py
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g /opt/spark-apps/clean_cyclistic.py
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g /opt/spark-apps/validate_cyclistic.py
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g /opt/spark-apps/eda_cyclistic.py

```

**6. Lihat hasil**

```bash
docker compose exec namenode hdfs dfs -ls /user/hadoop/cyclistic/output
docker compose exec namenode hdfs dfs -cat /user/hadoop/cyclistic/output/mapreduce_member_casual/part-00000

```

Hasil visualisasi grafik tersimpan di folder `hasil_visualisasi/`.

**7. Hentikan klaster**

```bash
docker compose stop     # data HDFS tetap ada
docker compose down     # PERINGATAN: data HDFS ikut terhapus

```

Setelah `docker compose down`, ulangi langkah 3 dan seterusnya.

## 7. Hasil Utama

Dari 3.541.683 baris data mentah, proses *data cleaning* menghasilkan **3.527.701 perjalanan valid** (durasi > 0 menit dan ≤ 1.440 menit), terdiri atas 2.175.108 perjalanan *member* dan 1.366.575 perjalanan *casual* pada data mentah:

1. **Pola Hari dan Jam Penggunaan:** Pengguna *member* lebih aktif pada hari kerja (*weekdays*) khususnya sore hari (jam pulang kerja), sedangkan pengguna *casual* lebih dominan pada akhir pekan (*weekend*), terutama siang hingga sore hari. Secara keseluruhan, Sabtu merupakan hari tersibuk (623.557 perjalanan) dan pukul 17.00–17.59 menjadi jam tersibuk (369.155 perjalanan).
2. **Waktu Penggunaan Tertinggi:** Kombinasi hari dan jam tertinggi secara keseluruhan dan pada kelompok *member* terjadi pada **Rabu pukul 17.00–17.59** (59.478 perjalanan keseluruhan; 40.843 perjalanan *member*), sementara puncak penggunaan *casual* terjadi pada **Sabtu pukul 14.00–14.59** (30.563 perjalanan).
3. **Jenis Sepeda dan Stasiun Terpopuler:** **Docked bike** menjadi jenis sepeda paling banyak digunakan oleh kedua kelompok (1.812.624 perjalanan *member* dan 1.140.025 perjalanan *casual*), diikuti *electric bike* dan *classic bike*. Stasiun paling populer untuk *casual* adalah **Streeter Dr & Grand Ave** (26.009 awal; 28.513 akhir), sedangkan bagi *member* adalah **Clark St & Elm St** (20.400 awal; 21.050 akhir).

## 8. Kendala Umum

| Masalah | Solusi |
| --- | --- |
| Live Nodes bernilai 0 | Cek `docker compose logs datanode`, tunggu 1 menit |
| `Permission denied` saat Spark menulis ke HDFS | Pastikan `HADOOP_USER_NAME: hadoop` ada di service Spark |
| `port is already allocated` | Ubah port sisi kiri di `docker-compose.yaml` |
| Container berhenti sendiri | Naikkan memori Docker minimal 6 GB |
| `python3` tidak ditemukan di NodeManager | Arahkan `sources.list` Debian Stretch ke `archive.debian.org` dan pasang `python3` |

```

```
