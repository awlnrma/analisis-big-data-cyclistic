
import os

# ==================================================
# 1. PENGATURAN DIREKTORI DAN LIBRARY
# ==================================================

os.environ["MPLCONFIGDIR"] = "/tmp/matplotlib-config"

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ==================================================
# 2. MEMBUAT SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("Cyclistic_Visualisasi")
    .master("spark://spark-master:7077")
    .getOrCreate()
)


# ==================================================
# 3. MEMBACA DATA PARQUET DARI HDFS
# ==================================================

input_path = (
    "hdfs://namenode:9000/user/hadoop/cyclistic/processed/"
    "cyclistic_tripdata_2020"
)

df = spark.read.parquet(input_path)

print("===== DATA BERHASIL DIMUAT =====")
print("Jumlah data:", df.count())


# ==================================================
# 4. MEMBUAT FOLDER PENYIMPANAN GRAFIK
# ==================================================

output_dir = "/opt/spark/hasil_visualisasi"

os.makedirs(output_dir, exist_ok=True)

print("Folder penyimpanan:", output_dir)


# ==================================================
# 5. AGREGASI JUMLAH PERJALANAN BERDASARKAN BULAN
# ==================================================

hasil_bulanan = (
    df.groupBy(F.month("started_at").alias("nomor_bulan"))
    .agg(
        F.count("ride_id").alias("jumlah_perjalanan")
    )
    .orderBy("nomor_bulan")
)

pdf_bulanan = hasil_bulanan.toPandas()

nama_bulan = [
    "Januari", "Februari", "Maret", "April",
    "Mei", "Juni", "Juli", "Agustus",
    "September", "Oktober", "November", "Desember"
]

pdf_bulanan["nama_bulan"] = pdf_bulanan["nomor_bulan"].apply(
    lambda x: nama_bulan[int(x) - 1]
)

plt.figure(figsize=(12, 6))

plt.bar(
    pdf_bulanan["nama_bulan"],
    pdf_bulanan["jumlah_perjalanan"]
)

plt.title("Jumlah Perjalanan Sepeda Berdasarkan Bulan")
plt.xlabel("Bulan")
plt.ylabel("Jumlah Perjalanan")
plt.xticks(rotation=45)
plt.grid(axis="y", linestyle="--", alpha=0.4)
plt.tight_layout()

plt.savefig(
    f"{output_dir}/01_perjalanan_per_bulan.png",
    dpi=300
)
plt.close()


# ==================================================
# 6. PERBANDINGAN MEMBER DAN CASUAL BERDASARKAN BULAN
# ==================================================

hasil_member_casual_bulan = (
    df.groupBy(F.month("started_at").alias("nomor_bulan"))
    .agg(
        F.sum(
            F.when(F.col("member_casual") == "member", 1)
            .otherwise(0)
        ).alias("jumlah_member"),

        F.sum(
            F.when(F.col("member_casual") == "casual", 1)
            .otherwise(0)
        ).alias("jumlah_casual")
    )
    .orderBy("nomor_bulan")
)

pdf_member_casual_bulan = hasil_member_casual_bulan.toPandas()

x = range(len(pdf_member_casual_bulan))
lebar = 0.4

plt.figure(figsize=(12, 6))

plt.bar(
    [i - lebar / 2 for i in x],
    pdf_member_casual_bulan["jumlah_member"],
    width=lebar,
    label="Member"
)

plt.bar(
    [i + lebar / 2 for i in x],
    pdf_member_casual_bulan["jumlah_casual"],
    width=lebar,
    label="Casual"
)

plt.title("Perbandingan Perjalanan Member dan Casual per Bulan")
plt.xlabel("Bulan")
plt.ylabel("Jumlah Perjalanan")
plt.xticks(
    list(x),
    [nama_bulan[int(m) - 1] for m in pdf_member_casual_bulan["nomor_bulan"]],
    rotation=45
)
plt.legend()
plt.grid(axis="y", linestyle="--", alpha=0.4)
plt.tight_layout()

plt.savefig(
    f"{output_dir}/02_member_casual_per_bulan.png",
    dpi=300
)
plt.close()


# ==================================================
# 7. JUMLAH PERJALANAN BERDASARKAN HARI
# ==================================================

hasil_harian = (
    df.groupBy(
        F.dayofweek("started_at").alias("nomor_hari")
    )
    .agg(
        F.count("ride_id").alias("jumlah_perjalanan")
    )
)

pdf_harian = hasil_harian.toPandas()

urutan_hari = [2, 3, 4, 5, 6, 7, 1]

nama_hari = {
    2: "Senin",
    3: "Selasa",
    4: "Rabu",
    5: "Kamis",
    6: "Jumat",
    7: "Sabtu",
    1: "Minggu"
}

pdf_harian["nama_hari"] = pdf_harian["nomor_hari"].map(nama_hari)

pdf_harian["urutan"] = pdf_harian["nomor_hari"].map(
    {hari: i for i, hari in enumerate(urutan_hari)}
)

pdf_harian = pdf_harian.sort_values("urutan")

plt.figure(figsize=(10, 6))

plt.bar(
    pdf_harian["nama_hari"],
    pdf_harian["jumlah_perjalanan"]
)

plt.title("Jumlah Perjalanan Sepeda Berdasarkan Hari")
plt.xlabel("Hari")
plt.ylabel("Jumlah Perjalanan")
plt.grid(axis="y", linestyle="--", alpha=0.4)
plt.tight_layout()

plt.savefig(
    f"{output_dir}/03_perjalanan_per_hari.png",
    dpi=300
)
plt.close()


# ==================================================
# 8. JUMLAH PERJALANAN BERDASARKAN JAM
# ==================================================

hasil_jam = (
    df.groupBy(F.hour("started_at").alias("jam"))
    .agg(
        F.count("ride_id").alias("jumlah_perjalanan")
    )
    .orderBy("jam")
)

pdf_jam = hasil_jam.toPandas()

plt.figure(figsize=(12, 6))

plt.plot(
    pdf_jam["jam"],
    pdf_jam["jumlah_perjalanan"],
    marker="o"
)

plt.title("Jumlah Perjalanan Sepeda Berdasarkan Jam")
plt.xlabel("Jam")
plt.ylabel("Jumlah Perjalanan")
plt.xticks(range(24))
plt.grid(linestyle="--", alpha=0.4)
plt.tight_layout()

plt.savefig(
    f"{output_dir}/04_perjalanan_per_jam.png",
    dpi=300
)
plt.close()


# ==================================================
# 9. HEATMAP PERBANDINGAN MEMBER DAN CASUAL
#    BERDASARKAN HARI DAN JAM
# ==================================================

hasil_hari_jam = (
    df.groupBy(
        F.dayofweek("started_at").alias("nomor_hari"),
        F.hour("started_at").alias("jam")
    )
    .agg(
        F.sum(
            F.when(F.col("member_casual") == "member", 1)
            .otherwise(0)
        ).alias("jumlah_member"),

        F.sum(
            F.when(F.col("member_casual") == "casual", 1)
            .otherwise(0)
        ).alias("jumlah_casual")
    )
)

pdf_hari_jam = hasil_hari_jam.toPandas()

pdf_hari_jam["nama_hari"] = pdf_hari_jam["nomor_hari"].map(nama_hari)

urutan_nama_hari = [
    "Senin", "Selasa", "Rabu", "Kamis",
    "Jumat", "Sabtu", "Minggu"
]

fig, axes = plt.subplots(1, 2, figsize=(18, 7))

for ax, kolom, judul in [
    (axes[0], "jumlah_member", "Member"),
    (axes[1], "jumlah_casual", "Casual")
]:

    pivot_data = pdf_hari_jam.pivot(
        index="nama_hari",
        columns="jam",
        values=kolom
    )

    pivot_data = pivot_data.reindex(
        index=urutan_nama_hari,
        columns=range(24)
    )

    gambar = ax.imshow(
        pivot_data.values,
        aspect="auto",
        cmap="YlOrRd"
    )

    ax.set_title(f"Pola Perjalanan {judul}")
    ax.set_xlabel("Jam")
    ax.set_ylabel("Hari")

    ax.set_xticks(range(24))
    ax.set_yticks(range(7))
    ax.set_yticklabels(urutan_nama_hari)

    fig.colorbar(
        gambar,
        ax=ax,
        label="Jumlah Perjalanan"
    )

fig.suptitle(
    "Heatmap Perbandingan Perjalanan Member dan Casual",
    fontsize=15
)

plt.tight_layout()

plt.savefig(
    f"{output_dir}/05_heatmap_member_casual.png",
    dpi=300
)
plt.close()


# ==================================================
# 10. JENIS SEPEDA BERDASARKAN MEMBER DAN CASUAL
# ==================================================

hasil_bike_user = (
    df.groupBy("member_casual", "rideable_type")
    .agg(
        F.count("ride_id").alias("jumlah_perjalanan")
    )
)

pdf_bike_user = hasil_bike_user.toPandas()

pivot_bike = pdf_bike_user.pivot(
    index="rideable_type",
    columns="member_casual",
    values="jumlah_perjalanan"
).fillna(0)

pivot_bike.plot(
    kind="bar",
    figsize=(10, 6)
)

plt.title("Jenis Sepeda Berdasarkan Kelompok Pengguna")
plt.xlabel("Jenis Sepeda")
plt.ylabel("Jumlah Perjalanan")
plt.xticks(rotation=0)
plt.legend(title="Kelompok Pengguna")
plt.grid(axis="y", linestyle="--", alpha=0.4)
plt.tight_layout()

plt.savefig(
    f"{output_dir}/06_jenis_sepeda_per_pengguna.png",
    dpi=300
)
plt.close()


# ==================================================
# 11. TOP 10 STASIUN AWAL BERDASARKAN PENGGUNA
# ==================================================

hasil_start_station = (
    df.filter(
        F.col("start_station_name").isNotNull() &
        (F.trim(F.col("start_station_name")) != "")
    )
    .groupBy("member_casual", "start_station_name")
    .agg(
        F.count("ride_id").alias("jumlah_perjalanan")
    )
)

window_start = Window.partitionBy("member_casual").orderBy(
    F.desc("jumlah_perjalanan")
)

hasil_start_top10 = (
    hasil_start_station
    .withColumn("peringkat", F.row_number().over(window_start))
    .filter(F.col("peringkat") <= 10)
)

pdf_start = hasil_start_top10.toPandas()

fig, axes = plt.subplots(1, 2, figsize=(17, 8))

for ax, pengguna in zip(axes, ["member", "casual"]):

    data = (
        pdf_start[pdf_start["member_casual"] == pengguna]
        .sort_values("jumlah_perjalanan")
    )

    ax.barh(
        data["start_station_name"],
        data["jumlah_perjalanan"]
    )

    ax.set_title(f"Top 10 Stasiun Awal - {pengguna.capitalize()}")
    ax.set_xlabel("Jumlah Perjalanan")
    ax.set_ylabel("Stasiun Awal")

fig.suptitle("10 Stasiun Awal Terpopuler Berdasarkan Pengguna")

plt.tight_layout()

plt.savefig(
    f"{output_dir}/07_top10_stasiun_awal.png",
    dpi=300
)
plt.close()


# ==================================================
# 12. TOP 10 STASIUN AKHIR BERDASARKAN PENGGUNA
# ==================================================

hasil_end_station = (
    df.filter(
        F.col("end_station_name").isNotNull() &
        (F.trim(F.col("end_station_name")) != "")
    )
    .groupBy("member_casual", "end_station_name")
    .agg(
        F.count("ride_id").alias("jumlah_perjalanan")
    )
)

window_end = Window.partitionBy("member_casual").orderBy(
    F.desc("jumlah_perjalanan")
)

hasil_end_top10 = (
    hasil_end_station
    .withColumn("peringkat", F.row_number().over(window_end))
    .filter(F.col("peringkat") <= 10)
)

pdf_end = hasil_end_top10.toPandas()

fig, axes = plt.subplots(1, 2, figsize=(17, 8))

for ax, pengguna in zip(axes, ["member", "casual"]):

    data = (
        pdf_end[pdf_end["member_casual"] == pengguna]
        .sort_values("jumlah_perjalanan")
    )

    ax.barh(
        data["end_station_name"],
        data["jumlah_perjalanan"]
    )

    ax.set_title(f"Top 10 Stasiun Akhir - {pengguna.capitalize()}")
    ax.set_xlabel("Jumlah Perjalanan")
    ax.set_ylabel("Stasiun Akhir")

fig.suptitle("10 Stasiun Akhir Terpopuler Berdasarkan Pengguna")

plt.tight_layout()

plt.savefig(
    f"{output_dir}/08_top10_stasiun_akhir.png",
    dpi=300
)
plt.close()


# ==================================================
# 13. MENAMPILKAN HASIL PENYIMPANAN
# ==================================================

print("\n===== VISUALISASI BERHASIL DIBUAT =====")

for nama_file in sorted(os.listdir(output_dir)):
    print(nama_file)

print("\nLokasi hasil visualisasi:", output_dir)

# ==================================================
# 14. MENGHENTIKAN SPARK
# ==================================================

spark.stop()
