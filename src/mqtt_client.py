import paho.mqtt.client as mqtt
import json
import logging
from queue import Queue

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DTBMQTTClient:
    def __init__(self, broker, port, message_queue):
        self.broker = broker
        self.port = port
        self.message_queue = message_queue
        self.client = None
        self.messages_received = 0
        
    def on_connect(self, client, userdata, flags, rc):
        """Callback when connection is established"""
        if rc == 0:
            logger.info("Connected to MQTT broker successfully")
            # Subscribe to all DTB device state messages
            client.subscribe("dtb/+/+/+/+/+/state")
            logger.info("Subscribed to dtb/+/+/+/+/+/state")
        else:
            logger.error(f"Connection failed with code {rc}")
    
    def on_disconnect(self, client, userdata, rc):
        """Callback when disconnected"""
        if rc != 0:
            logger.warning(f"Unexpected disconnection (code {rc})")
    
    def on_message(self, client, userdata, message):
        """Callback when message is received"""
        try:
            self.messages_received += 1
            
            # Parse payload
            payload = json.loads(message.payload.decode('utf-8'))
            
            # Extract device ID from topic
            # Topic format: dtb/server/tenant/group/device_type/device_id/state
            topic_parts = message.topic.split('/')
            device_id = topic_parts[5] if len(topic_parts) > 5 else 'unknown'
            
            # Add to processing queue
            self.message_queue.put({
                'device_id': device_id,
                'payload': payload,
                'topic': message.topic
            })
            
            if self.messages_received % 100 == 0:
                logger.info(f"Received {self.messages_received} messages, "
                           f"Queue size: {self.message_queue.qsize()}")
                           
        except Exception as e:
            logger.error(f"Error processing message: {e}")
    
    def start(self):
        """Start MQTT client"""
        self.client = mqtt.Client()
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message
        
        logger.info(f"Connecting to MQTT broker at {self.broker}:{self.port}")
        self.client.connect(self.broker, self.port, 60)
        
        # Start network loop
        self.client.loop_start()
    
    def stop(self):
        """Stop MQTT client"""
        if self.client:
            self.client.loop_stop()
            self.client.disconnect()
            
            
"""
import paho.mqtt.client as mqtt
import json
import logging
import ssl
import os
from queue import Queue
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DTBMQTTClient:
    def __init__(self, broker, port, username=None, password=None, use_tls=False, message_queue=None):
        self.broker = broker
        self.port = port
        self.username = username
        self.password = password
        self.use_tls = use_tls
        self.message_queue = message_queue or Queue()
        self.client = None
        self.messages_received = 0
        self.is_connected = False
        
    def on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            self.is_connected = True
            logger.info(f"✓ Connected to MQTT broker at {self.broker}:{self.port}")
            
            # Subscribe to all DTB device state messages
            client.subscribe("dtb/+/+/+/+/+/state")
            logger.info("✓ Subscribed to dtb/+/+/+/+/+/state")
            
            # Also subscribe to keepalive messages for monitoring
            client.subscribe("dtb/+/+/+/+/+/keepalive")
            logger.info("✓ Subscribed to keepalive topics")
        else:
            self.is_connected = False
            error_messages = {
                1: "Connection refused - incorrect protocol version",
                2: "Connection refused - invalid client identifier",
                3: "Connection refused - server unavailable",
                4: "Connection refused - bad username or password",
                5: "Connection refused - not authorized"
            }
            logger.error(f"✗ Connection failed: {error_messages.get(rc, f'Unknown error code {rc}')}")
    
    def on_disconnect(self, client, userdata, rc):
        self.is_connected = False
        if rc != 0:
            logger.warning(f"⚠ Unexpected disconnection (code {rc}). Reconnecting...")
        else:
            logger.info("Disconnected from MQTT broker")
    
    def on_message(self, client, userdata, message):
        try:
            self.messages_received += 1
            
            # Parse payload
            payload = json.loads(message.payload.decode('utf-8'))
            
            # Extract device ID from topic
            # Topic format: dtb/server/tenant/group/device_type/device_id/message_type
            topic_parts = message.topic.split('/')
            
            if len(topic_parts) >= 6:
                device_id = topic_parts[5]
                message_type = topic_parts[6] if len(topic_parts) > 6 else 'unknown'
            else:
                device_id = 'unknown'
                message_type = 'unknown'
            
            # Only process 'state' messages for storage
            if message_type == 'state':
                self.message_queue.put({
                    'device_id': device_id,
                    'payload': payload,
                    'topic': message.topic,
                    'message_type': message_type
                })
            
            if self.messages_received % 50 == 0:
                logger.info(f"📊 Received {self.messages_received} messages, Queue size: {self.message_queue.qsize()}")
                           
        except json.JSONDecodeError as e:
            logger.error(f"✗ JSON decode error: {e}")
        except Exception as e:
            logger.error(f"✗ Error processing message: {e}")
    
    def on_subscribe(self, client, userdata, mid, granted_qos):
        logger.info(f"✓ Subscription confirmed (QoS: {granted_qos})")
    
    def start(self):
        try:
            self.client = mqtt.Client(client_id=f"dtb_pipeline_{os.getpid()}")
            
            # Set callbacks
            self.client.on_connect = self.on_connect
            self.client.on_disconnect = self.on_disconnect
            self.client.on_message = self.on_message
            self.client.on_subscribe = self.on_subscribe
            
            # Set username and password if provided
            if self.username and self.password:
                self.client.username_pw_set(self.username, self.password)
                logger.info(f"✓ Authentication configured for user: {self.username}")
            
            # Configure TLS if needed
            if self.use_tls:
                self.client.tls_set(cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS)
                logger.info("✓ TLS/SSL enabled")
            
            logger.info(f"🔌 Connecting to MQTT broker at {self.broker}:{self.port}...")
            self.client.connect(self.broker, self.port, 60)
            
            # Start network loop
            self.client.loop_start()
            
        except Exception as e:
            logger.error(f"✗ Failed to start MQTT client: {e}")
            raise
    
    def stop(self):
        if self.client:
            self.client.loop_stop()
            self.client.disconnect()
            logger.info("MQTT client stopped")
    
    def get_stats(self):
        return {
            'connected': self.is_connected,
            'messages_received': self.messages_received,
            'queue_size': self.message_queue.qsize(),
            'broker': self.broker,
            'port': self.port
        }
"""