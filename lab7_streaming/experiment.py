import json
from pathlib import Path
import subprocess as sp
import sys
import time
from confluent_kafka import Consumer, TopicPartition
from services import BROKER, now, log


def start(service, name):
    with open('logs/'+name+'.jsonl','w') as stream:
        return sp.Popen([sys.executable,'-u','services.py',service],stdout=stream)


def events(name):
    file = Path('logs/'+name+'.jsonl')
    return [json.loads(s) for s in file.read_text().splitlines() if s.endswith('}')] if file.exists() else []


def monitor():
    tp = TopicPartition('vacancies',0)
    observer = Consumer({**BROKER,'group.id':'grade-1c','enable.auto.commit':False})
    end = observer.get_watermark_offsets(tp,timeout=15)[1]
    assert end==0 and observer.get_watermark_offsets(TopicPartition('answers',0),timeout=15)[1]==0
    sink = start('sink','sink')
    first = start('decision','before')
    started = time.monotonic()
    stamp = now()
    producer = start('producer','producer')
    metrics = []

    def measure(phase):
        offset = max(0,observer.committed([tp],timeout=10)[0].offset)
        count = observer.get_watermark_offsets(tp,timeout=10)[1]
        rows = (events('sink') or [{'rows':0}])[-1]['rows']
        point = dict(time=now(),phase=phase,seconds=round(time.monotonic()-started,3),
            end=count,offset=offset,lag=count-offset,iceberg=rows,pending=count-rows)
        metrics.append(point)
        print(point,flush=True)
        Path('results/lag.json').write_text(json.dumps(metrics,indent=2))

    def wait_for(test,phase,process,timeout=190):
        t = time.monotonic()
        tick = t
        while not test():
            if time.monotonic()-t>timeout or process.poll() not in (None,0) or sink.poll() not in (None,0):
                raise RuntimeError(phase)
            if time.monotonic()>=tick:
                measure(phase)
                tick += 10
            time.sleep(.05)

    assert producer.wait(timeout=45)==0
    wait_for(lambda:len(events('before'))>=75,'running',first)
    first.kill()
    first.wait()
    killed = time.monotonic()
    log(event='SIGKILL',pid=first.pid,returncode=first.returncode)
    measure('stopped')
    for sec in (30,60,90,120):
        time.sleep(max(0,killed+sec-time.monotonic()))
        measure('pause')
    pause = time.monotonic()-killed
    second = start('decision','after')
    log(event='restart',pid=second.pid)
    wait_for(lambda:sink.poll() is not None,'resumed',second)
    elapsed = time.monotonic()-started
    assert sink.returncode==0 and second.wait(timeout=30)==0
    measure('finished')
    observer.close()
    before,after = events('before'),events('after')
    assert [r['offset'] for r in before+after]==list(range(150))
    summary = dict(start=stamp,elapsed=elapsed,pause=pause,per_min=9000/elapsed,
        active_per_min=9000/(elapsed-pause),before=len(before),after=len(after),
        last_offset=before[-1]['offset'],first_after=after[0]['offset'],exit_code=first.returncode)
    Path('results/run.json').write_text(json.dumps(summary,indent=2))
    print(summary)


if __name__=='__main__':
    monitor()
