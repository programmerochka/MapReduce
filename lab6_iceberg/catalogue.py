"""Register final Spark metadata in SQLite. Verify actual Iceberg manifests."""
from pathlib import Path
import json
import sys
import zipfile
from pyiceberg.catalog.sql import SqlCatalog

root = Path('/lab/tools')
db = root / 'catalog.sqlite'
verify = '--verify' in sys.argv
catalog = SqlCatalog("lab", uri="sqlite:///" + str(db),
                     **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"})
if not verify and ('hh',) not in catalog.list_namespaces():
    catalog.create_namespace("hh")

report = []
for name in ['silver', 'gold']:
    key = 'hh.' + name
    metadata = root / 'warehouse' / 'hh' / name / 'metadata'
    version = (metadata / 'version-hint.text').read_text().strip()
    uri = (metadata / f'v{version}.metadata.json').as_uri()
    if not verify and not catalog.table_exists(key):
        catalog.register_table(key, uri)
    table = catalog.load_table(key)
    assert table.metadata_location == uri
    for branch in (['main', 'hw3'] if name == 'gold' else ['main']):
        snap = table.snapshot_by_name(branch)
        files = list(table.scan(snapshot_id=snap.snapshot_id).plan_files())
        assert all(Path(f.file.file_path.removeprefix('file:')).is_file() for f in files)
        rows = sum(f.file.record_count for f in files)
        assert rows == int(snap.summary['total-records'])
        report.append(dict(table=key, ref=branch, snapshot=snap.snapshot_id,
                           files=len(files), rows=rows))
        print(report[-1])
catalog.engine.dispose()
if not verify:
    Path('/lab/results/catalog.json').write_text(json.dumps(report,indent=2))
    with zipfile.ZipFile('/lab/iceberg.zip','w',zipfile.ZIP_DEFLATED) as z:
        z.write(db,db.name)
        for name in ['silver','gold']:
            for path in (root/'warehouse'/'hh'/name).rglob('*'):
                if path.is_file() and not path.name.endswith('.crc'):
                    z.write(path,path.relative_to(root))

