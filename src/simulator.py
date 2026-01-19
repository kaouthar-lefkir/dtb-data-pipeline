import paho.mqtt.client as mqtt
import json
import time
import random
from datetime import datetime
import logging
import os
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DTBDeviceSimulator:
    def __init__(self, device_id, broker, port):
        self.device_id = device_id
        self.broker = broker
        self.port = port
        self.client = mqtt.Client()
        self.message_num = 0
        
    def generate_sensor_data(self):
        """Generate realistic sensor data"""
        return {
            'environmental': {
                'temperature': round(random.uniform(18.0, 28.0), 2),
                'humidity': round(random.uniform(30.0, 70.0), 2),
                'pm25': round(random.uniform(0, 50), 2),
                'pm10': round(random.uniform(0, 100), 2),
                'ozone': round(random.uniform(0, 100), 2),
                'co2': round(random.uniform(400, 1000), 0),
                'ch2o': round(random.uniform(0, 0.5), 3),
                'tvoc': round(random.uniform(0, 2.0), 3),
                'pressure': round(random.uniform(1000, 1020), 2)
            }
        }
    
    def create_message(self):
        """Create DTB-format message"""
        self.message_num += 1
        
        return {
            'timestamp': int(datetime.now().timestamp() * 1000),
            'msgNum': self.message_num,
            'data': {
                'sensors': self.generate_sensor_data()
            }
        }
    
    def start(self, interval=5):
        """Start publishing messages"""
        self.client.connect(self.broker, self.port)
        self.client.loop_start()
        
        topic = f"dtb/server/tenant1/group1/env_sensor/{self.device_id}/state"
        logger.info(f"Device {self.device_id} started, publishing to {topic}")
        
        try:
            while True:
                message = self.create_message()
                payload = json.dumps(message)
                self.client.publish(topic, payload)
                
                if self.message_num % 20 == 0:
                    logger.info(f"Device {self.device_id}: Published message {self.message_num}")
                
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info(f"Device {self.device_id} stopping...")
            self.client.loop_stop()
            self.client.disconnect()

def simulate_multiple_devices(num_devices=5):
    """Simulate multiple DTB devices"""
    broker = os.getenv('MQTT_BROKER', 'localhost')
    port = int(os.getenv('MQTT_PORT', 1883))
    
    from threading import Thread
    
    devices = []
    for i in range(num_devices):
        device_id = f"dtb{i+1:02d}"
        device = DTBDeviceSimulator(device_id, broker, port)
        
        thread = Thread(target=device.start, args=(5,), daemon=True)
        thread.start()
        devices.append(device)
    
    logger.info(f"Started {num_devices} simulated devices")
    
    try:
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        logger.info("Stopping all devices...")

if __name__ == "__main__":
    simulate_multiple_devices(5)