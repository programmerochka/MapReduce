import json
from pathlib import Path
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.table import StaticTable
import pyarrow as pa
import pyarrow.csv as csv

ROOT = Path('/lab/tools')
TABLE = 'hh.answers'
fields = ['vacancy_id','grade','work_format','model','answered_at']
schema = pa.schema([(k, pa.int64() if k=='vacancy_id' else pa.string()) for k in fields])


def catalog():
    assert (ROOT/'catalog.sqlite').exists(), 'Restore lab6 first'
    return SqlCatalog('lab', uri='sqlite:////lab/tools/catalog.sqlite',
                      warehouse='file:///lab/tools/warehouse')


def save(path, data):
    Path(path).write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str))


def prepare():
    cat = catalog()
    silver = cat.load_table('hh.silver')
    rows = silver.scan(selected_fields=('source','vacancy_id','name','published_at')).to_arrow().to_pylist()
    rows.sort(key=lambda r:(r['published_at'],r['vacancy_id']),reverse=True)
    by_key = {(r['source'], r['vacancy_id']):r for r in rows}
    assert len(by_key)==len(rows)
    # В Silver из ДЗ 6 нет описания. Возвращаем его строго по составному ключу.
    folder = ROOT/'warehouse/hh/bronze/metadata'
    matches = 0
    if folder.exists():
        v = (folder/'version-hint.text').read_text().strip()
        bronze = StaticTable.from_metadata((folder/f'v{v}.metadata.json').as_uri())
        source = 'Iceberg Bronze'
        batches = bronze.scan(selected_fields=('source','vacancy_id','description')).to_arrow_batch_reader()
    else:
        source = 'CSV'
        batches = csv.open_csv('/work/tools/it_vacancies_2024.csv',
            convert_options=csv.ConvertOptions(include_columns=['source','vacancy_id','description']))
    for batch in batches:
        for record in batch.to_pylist():
            target = by_key.get((record['source'],int(record['vacancy_id'])))
            if target is not None:
                assert 'description' not in target
                target['description'] = record['description']
                matches += 1
    assert matches == len(rows)
    seen, jobs = set(), []
    for row in rows:
        description = row['description']
        if description not in seen:
            seen.add(description)
            jobs.append(row)
    batch = jobs[:150]
    assert len(batch)==len({r['vacancy_id'] for r in batch})==150
    assert all(r['description'] for r in batch)
    save('tools/input.json',batch)
    save('results/sample.json',[{k:r[k] for k in ('vacancy_id','published_at')} for r in batch])
    save('results/source.json',dict(silver_snapshot=silver.current_snapshot().snapshot_id,
         rows=len(rows), source=source, matched=matches, distinct=len(seen), selected=len(batch),
         first=batch[0]['vacancy_id'],last=batch[-1]['vacancy_id']))
    if not cat.table_exists(TABLE):
        cat.create_table(TABLE,schema=schema)
    assert cat.load_table(TABLE).scan().count()==0,'Use a fresh catalogue for another run'


if __name__=='__main__':
    prepare()
    print(Path('results/source.json').read_text())
