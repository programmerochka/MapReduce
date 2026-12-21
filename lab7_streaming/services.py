import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from confluent_kafka import Producer, Consumer
from jsonschema import Draft202012Validator, FormatChecker
from rules import MODEL, classify

BROKER = {'bootstrap.servers':'kafka:9092'}
validators = {t:Draft202012Validator(json.loads(Path(t+'.schema.json').read_text()),
              format_checker=FormatChecker()) for t in ['vacancies','answers']}


def now():
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds')


def log(**data):
    print(json.dumps(dict(time=now(),**data),ensure_ascii=False),flush=True)


def sender():
    return Producer({**BROKER,'enable.idempotence':True,'acks':'all','linger.ms':0})


def send(client, topic, row):
    validators[topic].validate(row)
    errors = []
    client.produce(topic,key=str(row['vacancy_id']),value=json.dumps(row,ensure_ascii=False),
                   on_delivery=lambda e,m:errors.append(e) if e else None)
    if client.flush(30) or errors:
        raise RuntimeError(errors)


def messages(topic, group):
    client = Consumer({**BROKER,'group.id':group,'auto.offset.reset':'earliest',
                       'enable.auto.commit':False,'session.timeout.ms':10000})
    client.subscribe([topic])
    try:
        while True:
            msg = client.poll(2)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            row = json.loads(msg.value())
            validators[topic].validate(row)
            yield client,msg,row
    finally:
        client.close()


def produce():
    client = sender()
    for r in json.loads(Path('tools/input.json').read_text()):
        row = {k:r[k] for k in ('vacancy_id','name','description')}
        send(client,'vacancies',dict(row,sent_at=now()))
        log(sent=r['vacancy_id'])


def decide():
    client = sender()
    for reader,msg,row in messages('vacancies','grade-1c'):
        grade,form = classify(row)
        time.sleep(1)
        send(client,'answers',dict(vacancy_id=row['vacancy_id'],grade=grade,
            work_format=form,model=MODEL,answered_at=now()))
        reader.commit(message=msg,asynchronous=False)
        log(offset=msg.offset(),vacancy_id=row['vacancy_id'],grade=grade,work_format=form)
        if msg.offset()==149:
            return


def sink():
    from storage import catalog, TABLE, schema, pa
    table = catalog().load_table(TABLE)
    ids = set(table.scan(selected_fields=('vacancy_id',)).to_arrow()['vacancy_id'].to_pylist())
    batch = []
    for reader,msg,row in messages('answers','iceberg-1c'):
        if row['vacancy_id'] not in ids:
            ids.add(row['vacancy_id'])
            batch.append(row)
        if len(batch)>=5 or len(ids)==150:
            if batch:
                table.append(pa.Table.from_pylist(batch,schema=schema))
                batch.clear()
            reader.commit(message=msg,asynchronous=False)
            log(offset=msg.offset(),rows=len(ids),snapshot=table.current_snapshot().snapshot_id)
            if len(ids)==150:
                return


if __name__=='__main__':
    {'producer':produce,'decision':decide,'sink':sink}[sys.argv[1]]()
