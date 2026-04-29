import json
import time
import random
import uuid
from datetime import datetime
from confluent_kafka import Producer

# --- KAFKA CONFIGURATION ---
# We are connecting to the Kafka broker exposed by Docker container on port 9092
conf = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'robotics_edge_simulator'
}
producer = Producer(conf)
TOPIC_NAME = 'robotics_telemetry'

def delivery_report(err, msg):
    """Callback triggered by Kafka to confirm if the message was successfully delivered."""
    if err is not None:
        print(f" Message delivery failed: {err}")
    else:
        print(f" Delivered to Kafka Topic '{msg.topic()}' -> {msg.value().decode('utf-8')}")

def generate_chaotic_telemetry():
    """Simulates real-time ROS2 telemetry with realistic hardware failures."""
    robots = ["TurtleBot_Waffle_01", "Sensmore_Rover_X", "AgriBot_V2", "Drone_Alpha"]
    
    # 1. The Clean Base Data
    data = {
        "message_id": str(uuid.uuid4()),
        "timestamp": datetime.utcnow().isoformat(),
        "robot_id": random.choice(robots),
        "diagnostics": {
            "cpu_temp_c": round(random.uniform(40.0, 85.0), 1),
            "battery_level_pct": round(random.uniform(10.0, 100.0), 1),
            "motor_status": random.choice(["OK", "OK", "OK", "WARNING"])
        },
        "odometry": {
            "velocity_linear_x": round(random.uniform(0.0, 2.5), 3),
            "velocity_angular_z": round(random.uniform(-1.0, 1.0), 3)
        },
        "lidar_points_captured": random.randint(15000, 25000)
    }

    # 2. Injecting Chaos (20% chance of something going wrong)
    chaos_chance = random.random()
    
    if chaos_chance < 0.05:
        # Chaos Scenario A: Network drop (Odometry module disconnected)
        print("\n SIMULATING HARDWARE GLITCH: Odometry Disconnected")
        data["odometry"] = None 

    elif chaos_chance < 0.10:
        # Chaos Scenario B: Sensor malfunction (Crazy outliers)
        print("\n SIMULATING SENSOR FAILURE: Battery reporting 999%")
        data["diagnostics"]["battery_level_pct"] = 999.9
        data["diagnostics"]["cpu_temp_c"] = -500.0

    elif chaos_chance < 0.15:
        # Chaos Scenario C: Software parsing error (String instead of Int)
        print("\n SIMULATING SOFTWARE BUG: String injected into LiDAR count")
        data["lidar_points_captured"] = "ERROR_READING_BUFFER"

    elif chaos_chance < 0.20:
        # Chaos Scenario D: Missing Timestamp (Clock sync failure)
        print("\n SIMULATING CLOCK SYNC DROP: No timestamp")
        data["timestamp"] = None

    return data

if __name__ == "__main__":
    print(f"🚀 Starting Robotics Edge Simulator...")
    print(f"📡 Connecting to Kafka at localhost:9092...")
    
    try:
        while True:
            # Generate the messy JSON event
            event = generate_chaotic_telemetry()
            
            # Convert Python dictionary to a JSON string, then encode it to bytes for Kafka
            json_payload = json.dumps(event).encode('utf-8')
            
            # Throw it onto the Kafka Conveyor Belt!
            producer.produce(
                topic=TOPIC_NAME, 
                value=json_payload, 
                callback=delivery_report
            )
            
            # Tell Kafka to actually send the messages in its queue
            producer.poll(0)
            
            # Wait 1.5 seconds before the next reading
            time.sleep(1.5)
            
    except KeyboardInterrupt:
        print("\n Simulation stopped. Flushing remaining messages to Kafka...")
        producer.flush()
        print("Done.")
