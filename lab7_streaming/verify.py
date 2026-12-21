import csv
import json
from pathlib import Path
from collections import Counter
from storage import catalog, TABLE, fields, save
from experiment import events
from services import validators

table = catalog().load_table(TABLE)
answers = table.scan().to_arrow()
assert answers.column_names == fields
rows = sorted(answers.to_pylist(),key=lambda r:r['answered_at'])
for row in rows:
    validators['answers'].validate(row)
sample = json.loads(Path('results/sample.json').read_text())
expected = [r['vacancy_id'] for r in sample]
sent = [r['sent'] for r in events('producer')]
got = [r['vacancy_id'] for r in rows]
logs = events('before')+events('after')
assert expected == sent == [r['vacancy_id'] for r in logs]
assert [(r['vacancy_id'],r['grade'],r['work_format']) for r in logs] == [
    (r['vacancy_id'],r['grade'],r['work_format']) for r in rows]
audit = dict(table=TABLE,sent=len(sent),rows=len(rows),unique=len(set(got)),
    duplicates=len(rows)-len(set(got)),missing=len(set(sent)-set(got)),
    extra=len(set(got)-set(sent)),snapshots=len(table.snapshots()))
assert Counter(sent)==Counter(got) and len(set(got))==150
save('results/check.json',audit)
save('results/distribution.json',{key:dict(Counter(r[key] for r in rows)) for key in fields[1:3]})
with open('results/answers.csv','w',encoding='utf-8',newline='') as f:
    writer = csv.DictWriter(f,fieldnames=fields)
    writer.writeheader()
    writer.writerows(rows)
print(audit)
print(Path('results/distribution.json').read_text())
print('Snapshot',table.current_snapshot().snapshot_id)
print('Columns',answers.column_names)
