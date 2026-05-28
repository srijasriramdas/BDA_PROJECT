from kafka import KafkaConsumer

consumer = KafkaConsumer(
    'uber_topic',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest'
)

counts = {}

print("Listening...\n")

for message in consumer:
    msg = message.value.decode('utf-8')
    area, event = msg.split(",")

    key = (area, event)
    counts[key] = counts.get(key, 0) + 1

    print("\nLive Counts:")
    for k, v in counts.items():
        print(f"{k[0]} {k[1]} -> {v}")