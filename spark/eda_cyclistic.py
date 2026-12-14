
from pyspark.sql import SparkSession

# ==================================================
# 1. MEMBUAT SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("Cyclistic_EDA")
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
# 3. MEMBUAT TEMPORARY VIEW
# ==================================================

df.createOrReplaceTempView("cyclistic_2020")

print("===== DATA BERHASIL DIMUAT =====")
print("Jumlah data:", df.count())


# ==================================================
# 4. ANALISIS JUMLAH PERJALANAN BERDASARKAN BULAN
# ==================================================

print("===== JUMLAH PERJALANAN BERDASARKAN BULAN =====")

query_bulanan = """
SELECT
    MONTH(started_at) AS nomor_bulan,
    DATE_FORMAT(started_at, 'MMMM') AS nama_bulan,
    COUNT(ride_id) AS jumlah_perjalanan
FROM cyclistic_2020
GROUP BY
    MONTH(started_at),
    DATE_FORMAT(started_at, 'MMMM')
ORDER BY nomor_bulan
"""

hasil_bulanan = spark.sql(query_bulanan)

hasil_bulanan.show(12, truncate=False)

# ==================================================
# 5. ANALISIS PERJALANAN MEMBER DAN CASUAL PER BULAN
# ==================================================

print("===== PERBANDINGAN MEMBER DAN CASUAL PER BULAN =====")

query_member_casual = """
SELECT
    MONTH(started_at) AS nomor_bulan,
    DATE_FORMAT(started_at, 'MMMM') AS nama_bulan,

    SUM(
        CASE
            WHEN member_casual = 'member' THEN 1
            ELSE 0
        END
    ) AS jumlah_member,

    SUM(
        CASE
            WHEN member_casual = 'casual' THEN 1
            ELSE 0
        END
    ) AS jumlah_casual,

    COUNT(ride_id) AS total_perjalanan

FROM cyclistic_2020

GROUP BY
    MONTH(started_at),
    DATE_FORMAT(started_at, 'MMMM')

ORDER BY nomor_bulan
"""

hasil_member_casual = spark.sql(query_member_casual)

hasil_member_casual.show(12, truncate=False)


# ==================================================
# 6. ANALISIS PERJALANAN BERDASARKAN JENIS SEPEDA
# ==================================================

print("===== PERJALANAN BERDASARKAN JENIS SEPEDA PER BULAN =====")

query_jenis_sepeda = """
SELECT
    MONTH(started_at) AS nomor_bulan,
    DATE_FORMAT(started_at, 'MMMM') AS nama_bulan,

    SUM(
        CASE
            WHEN rideable_type = 'classic_bike' THEN 1
            ELSE 0
        END
    ) AS classic_bike,

    SUM(
        CASE
            WHEN rideable_type = 'docked_bike' THEN 1
            ELSE 0
        END
    ) AS docked_bike,

    SUM(
        CASE
            WHEN rideable_type = 'electric_bike' THEN 1
            ELSE 0
        END
    ) AS electric_bike,

    COUNT(ride_id) AS total_perjalanan

FROM cyclistic_2020

GROUP BY
    MONTH(started_at),
    DATE_FORMAT(started_at, 'MMMM')

ORDER BY nomor_bulan
"""

hasil_jenis_sepeda = spark.sql(query_jenis_sepeda)

hasil_jenis_sepeda.show(12, truncate=False)


# ==================================================
# 7. ANALISIS PERJALANAN BERDASARKAN HARI
# ==================================================

print("===== JUMLAH PERJALANAN BERDASARKAN HARI =====")

query_harian = """
SELECT
    DAYOFWEEK(started_at) AS nomor_hari,
    DATE_FORMAT(started_at, 'EEEE') AS nama_hari,
    COUNT(ride_id) AS jumlah_perjalanan

FROM cyclistic_2020

GROUP BY
    DAYOFWEEK(started_at),
    DATE_FORMAT(started_at, 'EEEE')

ORDER BY
    CASE DAYOFWEEK(started_at)
        WHEN 2 THEN 1
        WHEN 3 THEN 2
        WHEN 4 THEN 3
        WHEN 5 THEN 4
        WHEN 6 THEN 5
        WHEN 7 THEN 6
        WHEN 1 THEN 7
    END
"""

hasil_harian = spark.sql(query_harian)

hasil_harian.show(7, truncate=False)


# ==================================================
# 8. ANALISIS PERJALANAN BERDASARKAN JAM
# ==================================================

print("===== JUMLAH PERJALANAN BERDASARKAN JAM =====")

query_jam = """
SELECT
    HOUR(started_at) AS jam,
    COUNT(ride_id) AS jumlah_perjalanan

FROM cyclistic_2020

GROUP BY
    HOUR(started_at)

ORDER BY
    jam
"""

hasil_jam = spark.sql(query_jam)

hasil_jam.show(24, truncate=False)


# ==================================================
# 9. ANALISIS PERJALANAN MEMBER DAN CASUAL BERDASARKAN JAM
# ==================================================

print("===== PERBANDINGAN PERJALANAN MEMBER DAN CASUAL BERDASARKAN JAM =====")

query_jam_member_casual = """
SELECT
    HOUR(started_at) AS jam,
    SUM(CASE
        WHEN member_casual = 'member' THEN 1
        ELSE 0
    END) AS jumlah_member,
    SUM(CASE
        WHEN member_casual = 'casual' THEN 1
        ELSE 0
    END) AS jumlah_casual,
    COUNT(ride_id) AS total_perjalanan
FROM cyclistic_2020
GROUP BY HOUR(started_at)
ORDER BY jam
"""

hasil_jam_member_casual = spark.sql(query_jam_member_casual)
hasil_jam_member_casual.show(24, truncate=False)


# ==================================================
# 10. PERBANDINGAN MEMBER DAN CASUAL BERDASARKAN HARI
# ==================================================

print("===== PERBANDINGAN PERJALANAN MEMBER DAN CASUAL BERDASARKAN HARI =====")

query_hari_member_casual = """
SELECT
    DATE_FORMAT(started_at, 'EEEE') AS nama_hari,

    SUM(
        CASE WHEN member_casual = 'member'
        THEN 1 ELSE 0 END
    ) AS jumlah_member,

    SUM(
        CASE WHEN member_casual = 'casual'
        THEN 1 ELSE 0 END
    ) AS jumlah_casual,

    COUNT(ride_id) AS total_perjalanan

FROM cyclistic_2020

GROUP BY
    DAYOFWEEK(started_at),
    DATE_FORMAT(started_at, 'EEEE')

ORDER BY
    CASE DAYOFWEEK(started_at)
        WHEN 2 THEN 1
        WHEN 3 THEN 2
        WHEN 4 THEN 3
        WHEN 5 THEN 4
        WHEN 6 THEN 5
        WHEN 7 THEN 6
        WHEN 1 THEN 7
    END
"""

hasil_hari_member_casual = spark.sql(query_hari_member_casual)

hasil_hari_member_casual.show(7, truncate=False)


# ==================================================
# 11. JUMLAH PERJALANAN BERDASARKAN KOMBINASI HARI DAN JAM
# ==================================================

print("===== JUMLAH PERJALANAN BERDASARKAN KOMBINASI HARI DAN JAM =====")

query_hari_jam = """
SELECT
    DAYOFWEEK(started_at) AS nomor_hari,
    DATE_FORMAT(started_at, 'EEEE') AS nama_hari,
    HOUR(started_at) AS jam,
    COUNT(ride_id) AS jumlah_perjalanan

FROM cyclistic_2020

GROUP BY
    DAYOFWEEK(started_at),
    DATE_FORMAT(started_at, 'EEEE'),
    HOUR(started_at)

ORDER BY
    CASE DAYOFWEEK(started_at)
        WHEN 2 THEN 1
        WHEN 3 THEN 2
        WHEN 4 THEN 3
        WHEN 5 THEN 4
        WHEN 6 THEN 5
        WHEN 7 THEN 6
        WHEN 1 THEN 7
    END,
    HOUR(started_at)
"""

hasil_hari_jam = spark.sql(query_hari_jam)

hasil_hari_jam.show(168, truncate=False)

# Mencari 10 kombinasi hari dan jam dengan perjalanan terbanyak
print("===== 10 KOMBINASI HARI DAN JAM TERBANYAK =====")

hasil_hari_jam.orderBy(
    __import__("pyspark").sql.functions.desc("jumlah_perjalanan")
).show(10, truncate=False)


# ==================================================
# 12. JENIS SEPEDA BERDASARKAN MEMBER DAN CASUAL
# ==================================================

print("===== JENIS SEPEDA BERDASARKAN MEMBER DAN CASUAL =====")

query_bike_user = """
SELECT
    member_casual,
    rideable_type,
    COUNT(ride_id) AS jumlah_perjalanan

FROM cyclistic_2020

GROUP BY
    member_casual,
    rideable_type

ORDER BY
    member_casual,
    jumlah_perjalanan DESC
"""

hasil_bike_user = spark.sql(query_bike_user)

hasil_bike_user.show(truncate=False)


# ==================================================
# 13. STASIUN AWAL BERDASARKAN MEMBER DAN CASUAL
# ==================================================

print("===== 10 STASIUN AWAL TERBANYAK BERDASARKAN MEMBER DAN CASUAL =====")

query_start_station = """
SELECT
    member_casual,
    start_station_name,
    COUNT(ride_id) AS jumlah_perjalanan

FROM cyclistic_2020

WHERE
    start_station_name IS NOT NULL
    AND TRIM(start_station_name) != ''

GROUP BY
    member_casual,
    start_station_name

ORDER BY
    member_casual,
    jumlah_perjalanan DESC
"""

hasil_start_station = spark.sql(query_start_station)

# Menampilkan 10 stasiun awal teratas untuk setiap kelompok pengguna
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, desc

window_start = Window.partitionBy("member_casual").orderBy(
    desc("jumlah_perjalanan")
)

hasil_start_station_rank = (
    hasil_start_station
    .withColumn("peringkat", row_number().over(window_start))
    .filter("peringkat <= 10")
    .select(
        "member_casual",
        "peringkat",
        "start_station_name",
        "jumlah_perjalanan"
    )
    .orderBy("member_casual", "peringkat")
)

hasil_start_station_rank.show(20, truncate=False)


# ==================================================
# 14. STASIUN AKHIR BERDASARKAN MEMBER DAN CASUAL
# ==================================================

print("===== 10 STASIUN AKHIR TERBANYAK BERDASARKAN MEMBER DAN CASUAL =====")

query_end_station = """
SELECT
    member_casual,
    end_station_name,
    COUNT(ride_id) AS jumlah_perjalanan

FROM cyclistic_2020

WHERE
    end_station_name IS NOT NULL
    AND TRIM(end_station_name) != ''

GROUP BY
    member_casual,
    end_station_name

ORDER BY
    member_casual,
    jumlah_perjalanan DESC
"""

hasil_end_station = spark.sql(query_end_station)

# Menampilkan 10 stasiun akhir teratas untuk setiap kelompok pengguna
window_end = Window.partitionBy("member_casual").orderBy(
    desc("jumlah_perjalanan")
)

hasil_end_station_rank = (
    hasil_end_station
    .withColumn("peringkat", row_number().over(window_end))
    .filter("peringkat <= 10")
    .select(
        "member_casual",
        "peringkat",
        "end_station_name",
        "jumlah_perjalanan"
    )
    .orderBy("member_casual", "peringkat")
)

hasil_end_station_rank.show(20, truncate=False)


# ==================================================
# 15. PERBANDINGAN MEMBER DAN CASUAL
#     BERDASARKAN KOMBINASI HARI DAN JAM
# ==================================================

print("===== PERBANDINGAN MEMBER DAN CASUAL BERDASARKAN HARI DAN JAM =====")

query_user_hari_jam = """
SELECT
    DAYOFWEEK(started_at) AS nomor_hari,
    DATE_FORMAT(started_at, 'EEEE') AS nama_hari,
    HOUR(started_at) AS jam,

    SUM(
        CASE WHEN member_casual = 'member'
        THEN 1 ELSE 0 END
    ) AS jumlah_member,

    SUM(
        CASE WHEN member_casual = 'casual'
        THEN 1 ELSE 0 END
    ) AS jumlah_casual,

    COUNT(ride_id) AS total_perjalanan

FROM cyclistic_2020

GROUP BY
    DAYOFWEEK(started_at),
    DATE_FORMAT(started_at, 'EEEE'),
    HOUR(started_at)

ORDER BY
    CASE DAYOFWEEK(started_at)
        WHEN 2 THEN 1
        WHEN 3 THEN 2
        WHEN 4 THEN 3
        WHEN 5 THEN 4
        WHEN 6 THEN 5
        WHEN 7 THEN 6
        WHEN 1 THEN 7
    END,
    HOUR(started_at)
"""

hasil_user_hari_jam = spark.sql(query_user_hari_jam)

hasil_user_hari_jam.show(168, truncate=False)

# 10 kombinasi hari-jam tertinggi untuk masing-masing kelompok
from pyspark.sql.functions import desc

print("===== 10 KOMBINASI TERTINGGI MEMBER =====")

hasil_user_hari_jam.orderBy(
    desc("jumlah_member")
).show(10, truncate=False)

print("===== 10 KOMBINASI TERTINGGI CASUAL =====")

hasil_user_hari_jam.orderBy(
    desc("jumlah_casual")
).show(10, truncate=False)

# ==================================================
# 16. MENGHENTIKAN SPARK
# ==================================================

spark.stop()