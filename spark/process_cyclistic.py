
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    count,
    when,
    sum
)
from pyspark.sql.types import DoubleType

# ==================================================
# 1. MEMBUAT SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("Cyclistic_Preprocessing")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

# ==================================================
# 2. MEMBACA DATASET DARI HDFS
# ==================================================

file_path = (
    "hdfs://namenode:9000/user/hadoop/cyclistic/raw/"
    "cyclistic_tripdata_2020.csv"
)

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .option("mode", "PERMISSIVE")
    .csv(file_path)
)

# ==================================================
# 3. MENGUBAH TIPE DATA
# ==================================================

df = (
    df
    .withColumn("started_at", to_timestamp(col("started_at"), "yyyy-MM-dd HH:mm:ss 'UTC'"))
    .withColumn("ended_at", to_timestamp(col("ended_at"), "yyyy-MM-dd HH:mm:ss 'UTC'"))
    .withColumn("start_lat", col("start_lat").cast(DoubleType()))
    .withColumn("start_lng", col("start_lng").cast(DoubleType()))
    .withColumn("end_lat", col("end_lat").cast(DoubleType()))
    .withColumn("end_lng", col("end_lng").cast(DoubleType()))
)

# ==================================================
# 4. MEMERIKSA STRUKTUR DATA SETELAH KONVERSI
# ==================================================

print("===== STRUKTUR DATA SETELAH KONVERSI =====")
df.printSchema()

# ==================================================
# 5. MEMERIKSA JUMLAH DATA
# ==================================================

print("===== JUMLAH BARIS DATA =====")
print("Total data:", df.count())

# ==================================================
# 6. MEMERIKSA NILAI KOSONG
# ==================================================

print("===== JUMLAH NILAI KOSONG PER KOLOM =====")

missing_expr = [
    sum(
        when(
            col(c).isNull() | (col(c) == ""),
            1
        ).otherwise(0)
    ).alias(c)
    for c in df.columns
]

df.select(missing_expr).show(truncate=False)

# ==================================================
# 7. MENAMPILKAN CONTOH DATA
# ==================================================

print("===== CONTOH DATA SETELAH KONVERSI =====")
df.show(5, truncate=False)

# ==================================================
# 8. MEMBERSIHKAN DATA BERDASARKAN KOLOM WAJIB
# ==================================================

df_clean = df.filter(
    col("ride_id").isNotNull() &
    (col("ride_id") != "") &
    col("started_at").isNotNull() &
    col("ended_at").isNotNull() &
    col("member_casual").isNotNull() &
    (col("member_casual") != "")
)

print("===== HASIL CLEANING DATA AWAL =====")
print("Jumlah data sebelum cleaning:", df.count())
print("Jumlah data setelah cleaning:", df_clean.count())

# ==================================================
# 9. MENGHITUNG DURASI PERJALANAN
# ==================================================

df_clean = df_clean.withColumn(
    "ride_length_minutes",
    (
        col("ended_at").cast("long") -
        col("started_at").cast("long")
    ) / 60
)

print("===== CONTOH DURASI PERJALANAN =====")
df_clean.select(
    "ride_id",
    "started_at",
    "ended_at",
    "ride_length_minutes"
).show(5, truncate=False)

# ==================================================
# 10. PEMBERSIHAN DURASI PERJALANAN
# ==================================================

print("===== PROSES PEMBERSIHAN DURASI =====")

# Jumlah data sebelum cleaning durasi
jumlah_sebelum_durasi = df_clean.count()

# Menghitung durasi nol atau negatif
jumlah_durasi_tidak_valid = df_clean.filter(
    col("ride_length_minutes") <= 0
).count()

# Menghitung durasi lebih dari 24 jam
jumlah_durasi_lebih_24_jam = df_clean.filter(
    col("ride_length_minutes") > 1440
).count()

# Mempertahankan durasi lebih dari 0
# dan maksimal 1440 menit (24 jam)
df_clean_valid = df_clean.filter(
    (col("ride_length_minutes") > 0) &
    (col("ride_length_minutes") <= 1440)
)

# Jumlah data setelah cleaning durasi
jumlah_setelah_durasi = df_clean_valid.count()

# Menghitung jumlah data yang dihapus
jumlah_dihapus_durasi = (
    jumlah_sebelum_durasi - jumlah_setelah_durasi
)

print("Jumlah data sebelum cleaning durasi:",
      jumlah_sebelum_durasi)

print("Durasi nol atau negatif:",
      jumlah_durasi_tidak_valid)

print("Durasi lebih dari 24 jam:",
      jumlah_durasi_lebih_24_jam)

print("Jumlah data setelah cleaning durasi:",
      jumlah_setelah_durasi)

print("Jumlah data dihapus:",
      jumlah_dihapus_durasi)

print("===== SELESAI PEMBERSIHAN DURASI =====")


# ==================================================
# 11. MENYIMPAN DATA HASIL PREPROCESSING KE HDFS
# ==================================================

output_path = (
    "hdfs://namenode:9000/user/hadoop/cyclistic/processed/"
    "cyclistic_tripdata_2020"
)

df_clean_valid.write.mode("overwrite").parquet(output_path)

print("===== PENYIMPANAN DATA BERHASIL =====")
print("Lokasi penyimpanan:", output_path)


# ==================================================
# 12. MEMVERIFIKASI DATA HASIL PREPROCESSING
# ==================================================

df_hasil = spark.read.parquet(output_path)

print("Jumlah data yang tersimpan:", df_hasil.count())

df_hasil.printSchema()

df_hasil = spark.read.parquet(output_path)

print("Jumlah data yang tersimpan:", df_hasil.count())

df_hasil.printSchema()

df_hasil.show(5, truncate=False)


# ==================================================
# 13. MENGHENTIKAN SPARK
# ==================================================

spark.stop()