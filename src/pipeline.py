import logging
import os
import time
from queue import Queue, Empty
from threading import Thread
from dotenv import load_dotenv

from mqtt_client import DTBMQTTClient
from storage import SensorStorage

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class DTBDataIngestionPipeline:
    def __init__(self):
        self.message_queue = Queue(maxsize=1000)
        self.storage = SensorStorage()
        self.mqtt_client = None
        self.running = False
        self.messages_stored = 0
        self.errors = 0
        
    def storage_worker(self):
        """Background thread for database writes"""
        logger.info("Storage worker started")
        
        while self.running:
            try:
                # Get message from queue with timeout
                msg = self.message_queue.get(timeout=1)
                
                # Extract data
                device_id = msg['device_id']
                payload = msg['payload']
                
                # Extract timestamp, sensors, and message number
                timestamp = payload.get('timestamp')
                sensors = payload.get('data', {}).get('sensors', {})
                message_num = payload.get('msgNum', 0)
                
                # Store to database
                self.storage.store_sensor_data(
                    device_id, timestamp, sensors, message_num
                )
                
                self.messages_stored += 1
                
                if self.messages_stored % 100 == 0:
                    logger.info(f"Stored {self.messages_stored} messages")
                
                self.message_queue.task_done()
                
            except Empty:
                continue
            except Exception as e:
                self.errors += 1
                logger.error(f"Storage error: {e}")
    
    def start(self):
        """Start the pipeline"""
        logger.info("Starting DTB Data Ingestion Pipeline")
        self.running = True
        
        # Start storage worker thread
        storage_thread = Thread(target=self.storage_worker, daemon=True)
        storage_thread.start()
        
        # Start MQTT client
        broker = os.getenv('MQTT_BROKER', 'localhost')
        port = int(os.getenv('MQTT_PORT', 1883))
        
        self.mqtt_client = DTBMQTTClient(broker, port, self.message_queue)
        self.mqtt_client.start()
        
        logger.info("Pipeline started successfully")
        
        try:
            # Keep main thread alive
            while True:
                time.sleep(10)
                logger.info(f"Status - Received: {self.mqtt_client.messages_received}, "
                           f"Stored: {self.messages_stored}, "
                           f"Queue: {self.message_queue.qsize()}, "
                           f"Errors: {self.errors}")
        except KeyboardInterrupt:
            logger.info("Shutting down...")
            self.stop()
    
    def stop(self):
        """Stop the pipeline"""
        self.running = False
        if self.mqtt_client:
            self.mqtt_client.stop()
        logger.info("Pipeline stopped")

if __name__ == "__main__":
    pipeline = DTBDataIngestionPipeline()
    pipeline.start()
    
""""
import logging
import os
import time
from queue import Queue, Empty
from threading import Thread
from dotenv import load_dotenv

from mqtt_client import DTBMQTTClient
from storage import SensorStorage

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class DTBDataIngestionPipeline:
    def __init__(self):
        self.message_queue = Queue(maxsize=1000)
        self.storage = SensorStorage()
        self.mqtt_client = None
        self.running = False
        self.messages_stored = 0
        self.errors = 0
        self.start_time = time.time()
        
    def storage_worker(self):
        logger.info("💾 Storage worker started")
        
        while self.running:
            try:
                msg = self.message_queue.get(timeout=1)
                
                device_id = msg['device_id']
                payload = msg['payload']
                
                timestamp = payload.get('timestamp')
                sensors = payload.get('data', {}).get('sensors', {})
                message_num = payload.get('msgNum', 0)
                
                self.storage.store_sensor_data(
                    device_id, timestamp, sensors, message_num
                )
                
                self.messages_stored += 1
                
                if self.messages_stored % 50 == 0:
                    logger.info(f"💾 Stored {self.messages_stored} messages to database")
                
                self.message_queue.task_done()
                
            except Empty:
                continue
            except Exception as e:
                self.errors += 1
                logger.error(f"✗ Storage error: {e}")
    
    def get_stats(self):
        uptime = time.time() - self.start_time
        mqtt_stats = self.mqtt_client.get_stats() if self.mqtt_client else {}
        
        return {
            'running': self.running,
            'uptime_seconds': int(uptime),
            'messages_received': mqtt_stats.get('messages_received', 0),
            'messages_stored': self.messages_stored,
            'queue_size': self.message_queue.qsize(),
            'errors': self.errors,
            'mqtt_connected': mqtt_stats.get('connected', False),
            'broker': mqtt_stats.get('broker', 'N/A'),
            'port': mqtt_stats.get('port', 0)
        }
    
    def start(self):
        logger.info("🚀 Starting DTB Data Ingestion Pipeline")
        self.running = True
        
        # Start storage worker thread
        storage_thread = Thread(target=self.storage_worker, daemon=True)
        storage_thread.start()
        
        # Get MQTT configuration from environment
        broker = os.getenv('MQTT_BROKER', 'localhost')
        port = int(os.getenv('MQTT_PORT', 1883))
        username = os.getenv('MQTT_USERNAME')
        password = os.getenv('MQTT_PASSWORD')
        use_tls = os.getenv('MQTT_USE_TLS', 'false').lower() == 'true'
        
        logger.info(f"📡 MQTT Configuration:")
        logger.info(f"   Broker: {broker}:{port}")
        logger.info(f"   Username: {username if username else 'None (anonymous)'}")
        logger.info(f"   TLS: {'Enabled' if use_tls else 'Disabled'}")
        
        # Start MQTT client
        self.mqtt_client = DTBMQTTClient(
            broker=broker,
            port=port,
            username=username,
            password=password,
            use_tls=use_tls,
            message_queue=self.message_queue
        )
        self.mqtt_client.start()
        
        logger.info("✓ Pipeline started successfully")
        
        try:
            while True:
                time.sleep(10)
                stats = self.get_stats()
                logger.info(
                    f"📊 Status - Uptime: {stats['uptime_seconds']}s | "
                    f"Received: {stats['messages_received']} | "
                    f"Stored: {stats['messages_stored']} | "
                    f"Queue: {stats['queue_size']} | "
                    f"Errors: {stats['errors']} | "
                    f"MQTT: {'✓' if stats['mqtt_connected'] else '✗'}"
                )
        except KeyboardInterrupt:
            logger.info("⚠ Shutting down...")
            self.stop()
    
    def stop(self):
        self.running = False
        if self.mqtt_client:
            self.mqtt_client.stop()
        logger.info("Pipeline stopped")

if __name__ == "__main__":
    pipeline = DTBDataIngestionPipeline()
    pipeline.start()
"""
