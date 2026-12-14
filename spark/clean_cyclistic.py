
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Membuat koneksi Spark
spark = (
    SparkSession.builder
    .appName("Cyclistic_Data_Cleaning")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

# Membaca data dari HDFS
file_path = (
    "hdfs://namenode:9000/user/hadoop/cyclistic/raw/"
    "cyclistic_tripdata_2020.csv"
)

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .csv(file_path)
)

# Konversi tipe data
from pyspark.sql.functions import to_timestamp
from pyspark.sql.types import DoubleType

df = (
    df
    .withColumn(
        "started_at",
        to_timestamp(col("started_at"), "yyyy-MM-dd HH:mm:ss 'UTC'")
    )
    .withColumn(
        "ended_at",
        to_timestamp(col("ended_at"), "yyyy-MM-dd HH:mm:ss 'UTC'")
    )
    .withColumn("start_lat", col("start_lat").cast(DoubleType()))
    .withColumn("start_lng", col("start_lng").cast(DoubleType()))
    .withColumn("end_lat", col("end_lat").cast(DoubleType()))
    .withColumn("end_lng", col("end_lng").cast(DoubleType()))
)

# Menghitung jumlah data awal
print("===== JUMLAH DATA SEBELUM CLEANING =====")
jumlah_awal = df.count()
print("Jumlah data:", jumlah_awal)

# Menghapus baris dengan kolom penting yang kosong
df_clean = df.filter(
    col("ride_id").isNotNull() &
    (col("ride_id") != "") &
    col("started_at").isNotNull() &
    col("ended_at").isNotNull() &
    col("member_casual").isNotNull() &
    (col("member_casual") != "")
)

from pyspark.sql.functions import unix_timestamp

# Menghitung durasi perjalanan dalam menit
df_clean = df_clean.withColumn(
    "ride_length_minutes",
    (
        unix_timestamp(col("ended_at")) -
        unix_timestamp(col("started_at"))
    ) / 60
)

# Menghitung jumlah perjalanan berdasarkan kategori durasi
print("===== DISTRIBUSI KATEGORI DURASI =====")

print("Durasi nol atau negatif:",
      df_clean.filter(
          col("ride_length_minutes") <= 0
      ).count())

print("Durasi positif sampai 1 menit:",
      df_clean.filter(
          (col("ride_length_minutes") > 0) &
          (col("ride_length_minutes") <= 1)
      ).count())

print("Durasi lebih dari 1 menit sampai 24 jam:",
      df_clean.filter(
          (col("ride_length_minutes") > 1) &
          (col("ride_length_minutes") <= 1440)
      ).count())

print("Durasi lebih dari 24 jam:",
      df_clean.filter(
          col("ride_length_minutes") > 1440
      ).count())


# Memeriksa persentil durasi perjalanan
print("===== PERSENTIL DURASI PERJALANAN =====")

persentil = df_clean.approxQuantile(
    "ride_length_minutes",
    [0.25, 0.50, 0.75, 0.90, 0.95, 0.99],
    0.01
)

print("Q1  :", persentil[0])
print("Q2  :", persentil[1])
print("Q3  :", persentil[2])
print("P90 :", persentil[3])
print("P95 :", persentil[4])
print("P99 :", persentil[5])


# Menampilkan 10 perjalanan dengan durasi terpanjang
print("===== 10 PERJALANAN DENGAN DURASI TERPANJANG =====")

df_clean.orderBy(
    col("ride_length_minutes").desc()
).select(
    "ride_id",
    "started_at",
    "ended_at",
    "ride_length_minutes",
    "rideable_type",
    "member_casual"
).show(10, truncate=False)


# Menampilkan 10 perjalanan dengan durasi negatif terendah
print("===== 10 PERJALANAN DENGAN DURASI NEGATIF TERENDAH =====")

df_clean.filter(
    col("ride_length_minutes") <= 0
).orderBy(
    col("ride_length_minutes").asc()
).select(
    "ride_id",
    "started_at",
    "ended_at",
    "ride_length_minutes",
    "rideable_type",
    "member_casual"
).show(10, truncate=False)


print("===== STATISTIK DURASI PERJALANAN =====")

df_clean.select(
    "ride_length_minutes"
).describe().show()

# Menghitung jumlah durasi nol atau negatif
print("===== PEMERIKSAAN DURASI TIDAK VALID =====")

durasi_tidak_valid = df_clean.filter(
    col("ride_length_minutes") <= 0
).count()

print("Jumlah durasi nol atau negatif:", durasi_tidak_valid)

# Pemeriksaan persentil durasi lebih lengkap
print("===== PERSENTIL DURASI LENGKAP =====")

persentil_lengkap = df_clean.approxQuantile(
    "ride_length_minutes",
    [0.00, 0.25, 0.50, 0.75, 0.90, 0.95, 0.99, 0.999, 1.00],
    0.01
)

print("Minimum :", persentil_lengkap[0])
print("Q1      :", persentil_lengkap[1])
print("Median  :", persentil_lengkap[2])
print("Q3      :", persentil_lengkap[3])
print("P90     :", persentil_lengkap[4])
print("P95     :", persentil_lengkap[5])
print("P99     :", persentil_lengkap[6])
print("P99.9   :", persentil_lengkap[7])
print("Maksimum:", persentil_lengkap[8])

print("===== CONTOH DATA DENGAN DURASI =====")

df_clean.select(
    "ride_id",
    "started_at",
    "ended_at",
    "ride_length_minutes",
    "member_casual"
).show(10, truncate=False)


# Menghitung jumlah data setelah pemeriksaan awal
print("===== JUMLAH DATA SETELAH PEMERIKSAAN AWAL =====")
jumlah_setelah = df_clean.count()
print("Jumlah data:", jumlah_setelah)

print("===== JUMLAH DATA YANG DIHAPUS =====")
print("Jumlah data dihapus:", jumlah_awal - jumlah_setelah)

spark.stop()
