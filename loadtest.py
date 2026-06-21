import requests
import threading
import time

url = "http://101.245.101.189/api/ping"

def send():
    while True:
        try:
            requests.get(url, timeout=1)
        except:
            pass

print("开始压测，按 Ctrl+C 停止")
for i in range(100):
    threading.Thread(target=send, daemon=True).start()

try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    print("压测已停止")