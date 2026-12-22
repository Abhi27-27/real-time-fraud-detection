"""Read the first few events from the `payments` topic, to check the simulator worked.

  py -3.13 peek.py            show 5 events
  py -3.13 peek.py 20         show 20 events
"""
import json
import sys

from confluent_kafka import Consumer

n = int(sys.argv[1]) if len(sys.argv) > 1 else 5
c = Consumer({"bootstrap.servers": "localhost:19092", "group.id": "peek", "auto.offset.reset": "earliest",
              "enable.auto.commit": False})
c.subscribe(["payments"])
seen = 0
while seen < n:
    msg = c.poll(5.0)
    if msg is None:
        print("No more messages (is the simulator running, or did it finish?)")
        break
    if msg.error():
        print("Error:", msg.error())
        continue
    ev = json.loads(msg.value())
    keys = list(ev)[:8]
    print(f"partition {msg.partition()} key={msg.key().decode()} type={ev['type']} fields={len(ev)} first: {keys}")
    seen += 1
c.close()
