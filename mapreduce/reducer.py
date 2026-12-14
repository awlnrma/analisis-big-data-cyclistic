import sys

current_user = None
total_trips = 0

for line in sys.stdin:
    line = line.strip()

    if not line:
        continue

    user_type, count = line.split("\t", 1)
    count = int(count)

    if current_user == user_type:
        total_trips += count
    else:
        if current_user is not None:
            print("{}\t{}".format(current_user, total_trips))

        current_user = user_type
        total_trips = count

# Mencetak kelompok terakhir
if current_user is not None:
    print("{}\t{}".format(current_user, total_trips))
