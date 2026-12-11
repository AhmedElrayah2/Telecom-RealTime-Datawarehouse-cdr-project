import json
import time
import uuid
import random
from datetime import datetime, timezone
from kafka import KafkaProducer

# 1. إعدادات الـ Producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9094'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
    
)

# دالة لتوليد بيانات مكالمة عشوائية (محاكاة الواقع)
def generate_cdr():
    call_types = ['VOICE', 'SMS', 'DATA']
    statuses = ['COMPLETED', 'DROPPED', 'BUSY']
    
    return {
        'call_id': str(uuid.uuid4()),
        'caller_number': f'+2499{random.randint(10000000, 99999999)}',
        'callee_number': f'+2491{random.randint(10000000, 99999999)}',
        'call_type': random.choice(call_types),
        'duration_seconds': random.randint(0, 600),
        'cell_tower_id': f'TOWER_{random.randint(100, 500)}',
        'status': random.choice(statuses),
    }

print("🚀 بدء محاكاة تدفق بيانات المكالمات... اضغط Ctrl+C للإيقاف.")

try:
    while True:
        cdr_data = generate_cdr()
        
        # 2. استخدام send بدلاً من produce
        future = producer.send(
            'telecom_data',
            key=cdr_data['call_id'].encode('utf-8'),
            value=cdr_data
        )
        
        print(f"📤 Sent: {cdr_data['call_id']} | Tower: {cdr_data['cell_tower_id']}")
        
        # محاكاة وصول مكالمة كل ثانية
        time.sleep(1)

except KeyboardInterrupt:
    print("\n🛑 تم إيقاف المحاكاة.")
finally:
    producer.flush()
    print("✅ تم إغلاق الـ Producer بأمان.")