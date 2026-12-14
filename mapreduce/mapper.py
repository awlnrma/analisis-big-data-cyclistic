import sys
import csv

reader = csv.reader(sys.stdin)

for row in reader:
    # Melewati header dan baris yang tidak lengkap
    if len(row) != 13:
        continue

    if row[0] == "ride_id":
        continue

    # Mengambil kolom member_casual di kolom ke-13
    member_casual = row[12].strip().lower()

    # Memastikan kategori pengguna valid
    if member_casual in ["member", "casual"]:
        print("{}\t1".format(member_casual))
