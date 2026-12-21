"""Дополнительная проверка стабильности правил. Не источник сообщений Kafka."""
import json
from pathlib import Path
from statistics import median
from time import perf_counter
from rules import classify, clean

data = json.loads(Path('tools/input.json').read_text(encoding='utf8'))
longest = sorted(data, key=lambda x:len(x['description']), reverse=True)[:20]


def whole(row):
    return classify(row)[1]


def chunks(row):
    words = clean(row['description']).split()
    parts = [' '.join(words[i:i+200]) for i in range(0,len(words),180)]
    votes = {classify(dict(row, description=part))[1] for part in parts}
    return next(v for v in ['гибрид','удалённо','офис','не указано'] if v in votes)


def bench(func):
    start = perf_counter()
    results = [func(r) for r in longest]
    return results, (perf_counter()-start)*1000


bench(whole)
bench(chunks)
a,b = [],[]
for i in range(10):
    for f in ([whole,chunks] if i%2 else [chunks,whole]):
        if f==whole:
            before,t = bench(f)
            a.append(t)
        else:
            after,t = bench(f)
            b.append(t)
out = dict(changed=sum(x!=y for x,y in zip(before,after)), whole_ms=median(a), chunks_ms=median(b),
           ratio=median(b)/median(a), times_whole=a, times_chunks=b,
           cases=[dict(vacancy_id=r['vacancy_id'],chars=len(r['description']),whole=x,chunks=y)
                  for r,x,y in zip(longest,before,after)])
Path('results/diagnostics.json').write_text(json.dumps(out,ensure_ascii=False,indent=2),encoding='utf8')
