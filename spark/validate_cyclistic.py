
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, sum, trim

# ==================================================
# 1. MEMBUAT SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("Cyclistic_Data_Validation")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

# ==================================================
# 2. MEMBACA DATA HASIL PREPROCESSING DARI HDFS
# ==================================================

input_path = (
    "hdfs://namenode:9000/user/hadoop/cyclistic/processed/"
    "cyclistic_tripdata_2020"
)

df = spark.read.parquet(input_path)

# ==================================================
# 3. MEMERIKSA MISSING VALUES
# ==================================================

print("===== PEMERIKSAAN MISSING VALUES =====")

missing_expr = []

for field in df.schema.fields:
    nama_kolom = field.name

    kondisi_missing = col(nama_kolom).isNull()

    # Memeriksa string kosong atau hanya spasi
    if field.dataType.simpleString() == "string":
        kondisi_missing = (
            kondisi_missing | (trim(col(nama_kolom)) == "")
        )

    missing_expr.append(
        sum(
            when(kondisi_missing, 1).otherwise(0)
        ).alias(nama_kolom)
    )

df.select(*missing_expr).show(truncate=False)


# ==================================================
# 4. VALIDASI DURASI PERJALANAN
# ==================================================

print("===== VALIDASI DURASI PERJALANAN =====")

# Durasi nol atau negatif
durasi_tidak_valid = df.filter(
    col("ride_length_minutes") <= 0
).count()

# Durasi lebih dari 24 jam
durasi_lebih_24_jam = df.filter(
    col("ride_length_minutes") > 1440
).count()

# Durasi NULL
durasi_null = df.filter(
    col("ride_length_minutes").isNull()
).count()

# Durasi minimum dan maksimum
df.selectExpr(
    "MIN(ride_length_minutes) AS durasi_minimum",
    "MAX(ride_length_minutes) AS durasi_maksimum"
).show()

print("Durasi nol atau negatif:", durasi_tidak_valid)
print("Durasi lebih dari 24 jam:", durasi_lebih_24_jam)
print("Durasi NULL:", durasi_null)

print("===== SELESAI VALIDASI DURASI =====")



# ==================================================
# 5. VALIDASI KATEGORI PENGGUNA DAN JENIS SEPEDA
# ==================================================

print("===== DISTRIBUSI KATEGORI PENGGUNA =====")

df.groupBy("member_casual") \
    .count() \
    .orderBy("member_casual") \
    .show(truncate=False)

print("===== DISTRIBUSI JENIS SEPEDA =====")

df.groupBy("rideable_type") \
    .count() \
    .orderBy("rideable_type") \
    .show(truncate=False)


# ==================================================
# 6. PEMERIKSAAN DUPLIKASI RIDE_ID
# ==================================================

print("===== PEMERIKSAAN DUPLIKASI RIDE_ID =====")

# Menghitung ride_id yang muncul lebih dari satu kali
duplikasi = (
    df.groupBy("ride_id")
    .count()
    .filter(col("count") > 1)
)

jumlah_id_duplikat = duplikasi.count()

# Menghitung jumlah baris duplikat di luar kemunculan pertama
jumlah_baris_duplikat = (
    duplikasi
    .select(
        sum(col("count") - 1).alias("total_duplikat")
    )
    .first()["total_duplikat"]
)

if jumlah_baris_duplikat is None:
    jumlah_baris_duplikat = 0

print("Jumlah ride_id yang duplikat:", jumlah_id_duplikat)
print("Jumlah baris duplikat:", jumlah_baris_duplikat)

print("===== SELESAI VALIDASI KATEGORI DAN DUPLIKASI =====")


# ==================================================
# 4. MENGHENTIKAN SPARK
# ==================================================

spark.stop()