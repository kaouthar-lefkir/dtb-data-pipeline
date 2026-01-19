import psycopg2
from datetime import datetime
import logging
import os
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class SensorStorage:
    def __init__(self, database_url=None):
        self.database_url = database_url or os.getenv('DATABASE_URL')
        
    def get_connection(self):
        """Get database connection"""
        return psycopg2.connect(self.database_url)
    
    def store_sensor_data(self, device_id, timestamp, sensors, message_num):
        """Store sensor readings from a single DTB message"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            # Parse timestamp
            if isinstance(timestamp, int):
                dt = datetime.fromtimestamp(timestamp / 1000)
            else:
                dt = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
            
            # Extract environmental sensors
            env_sensors = sensors.get('environmental', {})
            
            # Prepare batch insert
            readings = []
            sensor_mapping = {
                'temperature': ('Temperature', '°C'),
                'humidity': ('Humidity', '%'),
                'pm25': ('PM2.5', 'μg/m³'),
                'pm10': ('PM10', 'μg/m³'),
                'ozone': ('Ozone', 'ppb'),
                'co2': ('CO2', 'ppm'),
                'ch2o': ('Formaldehyde', 'mg/m³'),
                'tvoc': ('TVOC', 'mg/m³'),
                'pressure': ('Barometric Pressure', 'hPa')
            }
            
            for sensor_key, (display_name, unit) in sensor_mapping.items():
                if sensor_key in env_sensors:
                    value = env_sensors[sensor_key]
                    readings.append((
                        dt, device_id, sensor_key, 
                        display_name, value, unit, message_num
                    ))
            
            # Batch insert
            cursor.executemany(
                """
                INSERT INTO sensor_readings 
                (timestamp, device_id, sensor_type, sensor_name, value, unit, message_num)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (timestamp, device_id, sensor_type) DO UPDATE
                SET value = EXCLUDED.value, message_num = EXCLUDED.message_num
                """,
                readings
            )
            
            # Update device last_seen
            cursor.execute(
                """
                INSERT INTO devices (device_id, device_name, last_seen, status)
                VALUES (%s, %s, %s, 'active')
                ON CONFLICT (device_id) DO UPDATE
                SET last_seen = EXCLUDED.last_seen, status = 'active'
                """,
                (device_id, device_id, dt)
            )
            
            conn.commit()
            logger.debug(f"Stored {len(readings)} readings for device {device_id}")
            
        except Exception as e:
            conn.rollback()
            logger.error(f"Error storing sensor data: {e}")
            raise
        finally:
            cursor.close()
            conn.close()
    
    def get_recent_readings(self, device_id=None, hours=1):
        """Retrieve recent sensor readings"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            if device_id:
                cursor.execute(
                    """
                    SELECT timestamp, device_id, sensor_name, value, unit
                    FROM sensor_readings
                    WHERE device_id = %s 
                      AND timestamp >= NOW() - INTERVAL '%s hours'
                    ORDER BY timestamp DESC
                    """,
                    (device_id, hours)
                )
            else:
                cursor.execute(
                    """
                    SELECT timestamp, device_id, sensor_name, value, unit
                    FROM sensor_readings
                    WHERE timestamp >= NOW() - INTERVAL '%s hours'
                    ORDER BY timestamp DESC
                    """,
                    (hours,)
                )
            
            return cursor.fetchall()
            
        finally:
            cursor.close()
            conn.close()