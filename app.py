from flask import Flask, render_template
from flask_socketio import SocketIO
from kafka import KafkaConsumer
import threading
from datetime import datetime
import time

app = Flask(__name__)
socketio = SocketIO(app, cors_allowed_origins="*",async_mode="threading")

# ---------------- GLOBAL DATA ---------------- #

counts = {}
locations = {}
logs = []

# 📍 AREA COORDS
AREA_COORDS = {
    "Miyapur": {"x": 230, "y": 55},
    "Kondapur": {"x": 240, "y": 165},
    "Gachibowli": {"x": 150, "y": 240},
    "Madhapur": {"x": 330, "y": 210},
    "Tellapur": {"x": 70, "y": 200},
    "Narsingi": {"x": 220, "y": 360},
    "Secunderabad": {"x": 560, "y": 190},
    "Charminar": {"x": 540, "y": 380},
    "Uppal": {"x": 720, "y": 300}
}

# ---------------- ROUTES ---------------- #

@app.route("/")
def dashboard():
    return render_template("dashboard.html")

@app.route("/map")
def map_view():
    return render_template("map.html")

@app.route("/analytics")
def analytics():
    return render_template("analytics.html")

@app.route("/logs")
def logs_page():
    return render_template("logs.html")

# ---------------- KAFKA CONSUMER ---------------- #

def consume_kafka():
    print("👀 Kafka thread started and waiting...")
    time.sleep(3)

    consumer = KafkaConsumer(
        'uber_topic',
        bootstrap_servers='127.0.0.1:9092',
        api_version=(0, 10),
        auto_offset_reset='latest'
    )

    print("✅ Kafka Consumer Running...")

    for message in consumer:
        msg = message.value.decode('utf-8')
        print("📥", msg)

        # LOGS
        logs.append({
            "time": datetime.now().strftime("%H:%M:%S"),
            "message": msg
        })
        if len(logs) > 20:
            logs.pop(0)

        # PARSE
        try:
            area, event = msg.split(",")
        except:
            continue

        # COUNTS
        key = f"{area}-{event}"
        counts[key] = counts.get(key, 0) + 1

        # LOCATIONS
        if area in AREA_COORDS:
            locations[area] = AREA_COORDS[area]

        print("🚀 EMITTING TO FRONTEND...")

        # ✅ EMIT DATA
        socketio.emit("update", {
            "counts": counts,
            "locations": locations,
            "logs": logs
        })


# ---------------- START THREAD ---------------- #

socketio.start_background_task(consume_kafka)   


# ---------------- MAIN ---------------- #

if __name__ == "__main__":
    print("🚀 Starting Kafka background task...")

    socketio.start_background_task(consume_kafka)   # 🔥 THIS LINE IS CRITICAL

    socketio.run(app, host="0.0.0.0", port=5000, debug=False)