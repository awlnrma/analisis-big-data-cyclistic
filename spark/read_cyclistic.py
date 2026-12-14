from pyspark.sql import SparkSession

# Membuat Spark Session
spark = (
    SparkSession.builder
    .appName("Cyclistic_Read_HDFS")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

# Menentukan lokasi dataset di HDFS
file_path = (
    "hdfs://namenode:9000/user/hadoop/cyclistic/raw/"
    "cyclistic_tripdata_2020.csv"
)

# Membaca file CSV dari HDFS
df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .option("mode", "PERMISSIVE")
    .csv(file_path)
)

# Menampilkan struktur kolom
print("===== STRUKTUR DATA CYCLISTIC =====")
df.printSchema()

# Menampilkan lima baris pertama
print("===== LIMA DATA PERTAMA =====")
df.show(5, truncate=False)

# Menampilkan jumlah kolom
print("Jumlah kolom:", len(df.columns))

# Menghentikan Spark
spark.stop()
