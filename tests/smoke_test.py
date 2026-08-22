import json, time, uuid
from confluent_kafka import Producer, Consumer

BROKER = "localhost:9092"
TOPIC = "eventos"

marca = str(uuid.uuid4())
p = Producer({"bootstrap.servers": BROKER})
t0 = time.time_ns()
p.produce(TOPIC, key=b"10.0.0.1",
          value=json.dumps({"marca": marca, "ts_event": t0}).encode())
p.flush(10)
print(f"[OK] Mensaje producido en '{TOPIC}'")

c = Consumer({"bootstrap.servers": BROKER,
              "group.id": f"smoke-{uuid.uuid4()}",
              "auto.offset.reset": "latest",
              "enable.auto.commit": False})
c.subscribe([TOPIC])

# Reenviamos tras el rebalanceo para no perder el mensaje
c.poll(5.0)
t0 = time.time_ns()
p.produce(TOPIC, key=b"10.0.0.1",
          value=json.dumps({"marca": marca, "ts_event": t0}).encode())
p.flush(10)

encontrado = False
fin = time.time() + 15
while time.time() < fin and not encontrado:
    msg = c.poll(1.0)
    if msg is None or msg.error():
        continue
    datos = json.loads(msg.value())
    if datos.get("marca") == marca:
        lat_ms = (time.time_ns() - datos["ts_event"]) / 1e6
        print(f"[OK] Mensaje consumido. Latencia extremo a extremo: {lat_ms:.2f} ms")
        print(f"     particion={msg.partition()} offset={msg.offset()}")
        encontrado = True

c.close()
print("[OK] Arquitectura base validada." if encontrado
      else "[ERROR] No se recibio el mensaje. Revisa los listeners.")