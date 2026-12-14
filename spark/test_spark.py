from pyspark.sql import SparkSession

# Membuat koneksi ke Spark Standalone
spark = (
    SparkSession.builder
    .appName("Cyclistic_Test_Spark")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

# Membuat data sederhana
data = list(range(1, 101))

# Membagi data menjadi beberapa partisi
rdd = spark.sparkContext.parallelize(data, 2)

# Menghitung jumlah data
total = rdd.count()

print("================================")
print("PENGUJIAN APACHE SPARK")
print("================================")
print("Jumlah data:", total)
print("Jumlah partisi:", rdd.getNumPartitions())
print("Spark Master:", spark.sparkContext.master)
print("Status:", "BERHASIL" if total == 100 else "GAGAL")

spark.stop()