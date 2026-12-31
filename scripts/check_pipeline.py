"""Live producer -> Kafka -> Flink contract check. Requires an idle test pipeline."""
import json
import random
import sys
import time
from pathlib import Path
from urllib.request import urlopen
from uuid import uuid4
from kafka import KafkaConsumer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from producer import scenarios as s
from producer.kafka_producer import create_producer, send_event
from flink.preprocessing import validate_log


def main():
    with urlopen("http://localhost:8081/jobs/overview", timeout=5) as f:
        job, = [j for j in json.load(f)["jobs"] if j["state"] == "RUNNING"]
    if "Early IP" not in job["name"]:
        raise SystemExit("Expected SIEM_EARLY=1")
    c = KafkaConsumer(bootstrap_servers="localhost:9092", group_id=None, enable_auto_commit=False)
    topics = ["auth-logs","invalid-logs","security-prealerts","security-alerts","security-metrics"]
    parts = [TopicPartition(t,p) for t in topics for p in c.partitions_for_topic(t)]
    c.assign(parts)
    for p,end in c.end_offsets(parts).items():
        c.seek(p,end)
    producer = create_producer(bootstrap_servers="localhost:9092")
    prefix = "10.244.%d." % random.randrange(1,255)
    user = "integration_"+uuid4().hex[:10]
    events = (s.brute_force(prefix+"1",user,count=20)
              + s.multiple_accounts(prefix+"2")
              + s.multiple_ips(user+"_distributed")
              + s.success_after_failures(prefix+"3",user+"_success")
              + s.invalid_logs())
    source = {e["event_id"]:e for e in events}
    invalid = {k for k,e in source.items() if validate_log(json.dumps(e))[1]}
    expected = {"REPEATED_FAILURES","BRUTE_FORCE","CRITICAL_BRUTE_FORCE",
                "DISTRIBUTED_ATTACK","PASSWORD_SPRAYING","SUCCESS_AFTER_FAILURES"}
    fast = {"REPEATED_FAILURES","BRUTE_FORCE","CRITICAL_BRUTE_FORCE"}
    seen, rejected, early, final = set(), set(), set(), set()
    metric = False
    start = time.time()
    try:
        for e in events:
            if not send_event(producer,e,topic="auth-logs",verbose=False):
                raise RuntimeError("Kafka delivery failed")
        for i in range(90):
            pulse = s.create_event("192.0.2.%d"%(1+i),user+"_pulse","SUCCESS")
            producer.send("auth-logs",key=pulse["source_ip"],value=pulse,partition=i%3).get(timeout=10)
            for part,batch in c.poll(timeout_ms=350).items():
                for msg in batch:
                    obj=json.loads(msg.value)
                    if part.topic=="security-metrics":
                        if start*1000 < obj["window_end_ms"] <= start*1000+60000 and obj["total_failed"]==35:
                            metric=True
                        continue
                    e=json.loads(obj["raw_log"]) if part.topic=="invalid-logs" else obj
                    eid=e.get("event_id")
                    if eid not in source:
                        continue
                    if part.topic=="auth-logs":
                        if e!=source[eid] or (msg.key.decode() if msg.key else None)!=e.get("source_ip"):
                            raise ValueError("Payload or Kafka key changed")
                        seen.add(eid)
                    elif part.topic=="invalid-logs":
                        rejected.add(eid)
                    elif part.topic=="security-prealerts":
                        early.add(e["alert_type"])
                    else:
                        final.add(e["alert_type"])
            if seen==set(source) and rejected==invalid and early==fast and final==expected and metric:
                print("PASS",len(seen),"messages,",len(rejected),"rejets, 35 échecs, 3 règles anticipées, 6 règles finales")
                return
            time.sleep(.75)
        raise RuntimeError((len(seen),len(rejected),early,final,metric))
    finally:
        producer.close()
        c.close()


if __name__=="__main__":
    main()
