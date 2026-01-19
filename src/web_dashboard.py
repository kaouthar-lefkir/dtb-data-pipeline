from flask import Flask, render_template, jsonify, request
from flask_cors import CORS
import psycopg2
import os
from dotenv import load_dotenv
from datetime import datetime, timedelta
import traceback

load_dotenv()

app = Flask(__name__)
CORS(app)

DATABASE_URL = os.getenv('DATABASE_URL')

def get_db_connection():
    return psycopg2.connect(DATABASE_URL)

@app.route('/')
def index():
    return render_template('dashboard.html')

@app.route('/api/stats')
def get_stats():
    """Get overall system statistics"""
    conn = get_db_connection()
    cursor = conn.cursor()
    
    try:
        # Total readings
        cursor.execute("SELECT COUNT(*) FROM sensor_readings")
        total_readings = cursor.fetchone()[0]
        
        # Active devices
        cursor.execute("SELECT COUNT(DISTINCT device_id) FROM devices WHERE status = 'active'")
        active_devices = cursor.fetchone()[0]
        
        # Readings in last hour
        cursor.execute("""
            SELECT COUNT(*) FROM sensor_readings 
            WHERE timestamp >= NOW() - INTERVAL '1 hour'
        """)
        recent_readings = cursor.fetchone()[0]
        
        # Last update time
        cursor.execute("SELECT MAX(timestamp) FROM sensor_readings")
        last_update = cursor.fetchone()[0]
        
        return jsonify({
            'total_readings': total_readings,
            'active_devices': active_devices,
            'recent_readings': recent_readings,
            'last_update': last_update.isoformat() if last_update else None
        })
    except Exception as e:
        print(f"Error in get_stats: {e}")
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500
    finally:
        cursor.close()
        conn.close()

@app.route('/api/devices')
def get_devices():
    """Get list of all devices with their status"""
    conn = get_db_connection()
    cursor = conn.cursor()
    
    try:
        cursor.execute("""
            SELECT 
                d.device_id,
                d.device_name,
                d.location,
                d.last_seen,
                d.status,
                COUNT(sr.id) as reading_count
            FROM devices d
            LEFT JOIN sensor_readings sr ON d.device_id = sr.device_id
            GROUP BY d.device_id, d.device_name, d.location, d.last_seen, d.status
            ORDER BY d.last_seen DESC
        """)
        
        devices = []
        for row in cursor.fetchall():
            devices.append({
                'device_id': row[0],
                'device_name': row[1],
                'location': row[2],
                'last_seen': row[3].isoformat() if row[3] else None,
                'status': row[4],
                'reading_count': row[5]
            })
        
        return jsonify(devices)
    except Exception as e:
        print(f"Error in get_devices: {e}")
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500
    finally:
        cursor.close()
        conn.close()

@app.route('/api/recent-readings')
def get_recent_readings():
    """Get recent sensor readings"""
    limit = int(request.args.get('limit', 100))
    
    conn = get_db_connection()
    cursor = conn.cursor()
    
    try:
        cursor.execute("""
            SELECT 
                timestamp,
                device_id,
                sensor_name,
                value,
                unit
            FROM sensor_readings
            ORDER BY timestamp DESC
            LIMIT %s
        """, (limit,))
        
        readings = []
        for row in cursor.fetchall():
            readings.append({
                'timestamp': row[0].isoformat(),
                'device_id': row[1],
                'sensor_name': row[2],
                'value': row[3],
                'unit': row[4]
            })
        
        return jsonify(readings)
    except Exception as e:
        print(f"Error in get_recent_readings: {e}")
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500
    finally:
        cursor.close()
        conn.close()

@app.route('/api/sensor-chart/')
def get_sensor_chart_data(device_id):
    """Get time-series data for charts"""
    hours = int(request.args.get('hours', 1))
    
    conn = get_db_connection()
    cursor = conn.cursor()
    
    try:
        cursor.execute("""
            SELECT 
                timestamp,
                sensor_name,
                value
            FROM sensor_readings
            WHERE device_id = %s
              AND timestamp >= NOW() - INTERVAL '%s hours'
            ORDER BY timestamp ASC
        """, (device_id, hours))
        
        data = {}
        for row in cursor.fetchall():
            sensor_name = row[1]
            if sensor_name not in data:
                data[sensor_name] = {'timestamps': [], 'values': []}
            
            data[sensor_name]['timestamps'].append(row[0].isoformat())
            data[sensor_name]['values'].append(row[2])
        
        return jsonify(data)
    except Exception as e:
        print(f"Error in get_sensor_chart_data: {e}")
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500
    finally:
        cursor.close()
        conn.close()

if __name__ == '__main__':
    port = int(os.getenv('WEB_PORT', 8080))
    print(f"🚀 Starting web dashboard on http://0.0.0.0:{port}")
    print(f"📊 Access dashboard at http://localhost:{port}")
    app.run(host='0.0.0.0', port=port, debug=True)