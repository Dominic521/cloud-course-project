from flask import Flask, jsonify
import redis
import os
import socket

app = Flask(__name__)

# 从环境变量读取Redis配置
REDIS_HOST = os.environ.get('REDIS_HOST', 'localhost')
REDIS_PORT = int(os.environ.get('REDIS_PORT', 6379))
REDIS_PASSWORD = os.environ.get('REDIS_PASSWORD', '')

# 连接Redis
try:
    redis_client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        password=REDIS_PASSWORD if REDIS_PASSWORD else None,
        decode_responses=True
    )
    redis_client.ping()
    redis_connected = True
except Exception as e:
    redis_connected = False
    print(f"Redis连接失败: {e}")

@app.route('/')
def hello():
    return {'message': 'Cloud Computing Course Project'}

@app.route('/api/ping')
def ping():
    return jsonify({'status': 'ok'})

@app.route('/api/health')
def health():
    return jsonify({
        'status': 'healthy',
        'redis': 'connected' if redis_connected else 'disconnected',
        'hostname': socket.gethostname()
    })

@app.route('/api/test_redis')
def test_redis():
    if not redis_connected:
        return jsonify({'error': 'Redis not connected'}), 500
    try:
        redis_client.set('test_key', 'Hello from Flask!')
        value = redis_client.get('test_key')
        return jsonify({'redis_test': 'success', 'value': value})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=False)