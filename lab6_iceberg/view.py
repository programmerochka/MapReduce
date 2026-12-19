"""Build a local read-only viewer from Spark and PyIceberg output."""
from pathlib import Path
from html import escape
import json

root = Path(__file__).parent / 'results'
sections = dict(bronze=['bronze','checks'], silver=['months'], gold=['verification'],
                history=['snapshots','refs'], changes=['versions'], catalog=['catalog'],
                archive=['archive_hw3','archive_main'])
html = """<!doctype html><meta charset="utf-8"><title>Iceberg | Результаты</title>
<style>body{background:#edf1f4;margin:0 auto;width:1100px;font:22px Arial}
section{margin:28px 0;background:#142737;color:#f5f8fa;padding:22px 28px}
h3{margin:0 0 12px;color:#67dfc3;font: bold 22px Consolas}
table{width:100%;border-collapse:collapse;font:21px Consolas}
td,th{text-align:right;padding:8px 6px;border-top:1px solid #384756}
th{color:#b3c9de;font-size:20px}table+h3{margin-top:24px}
td:first-child,th:first-child{text-align:left}</style>"""
for group, names in sections.items():
    html += f'<section id="{group}">'
    for name in names:
        rows = json.loads((root/(name+'.json')).read_text(encoding='utf8'))
        if name=='checks':
            rows=[dict(list(rows[0].items())[4:])]
        html += '<h3>'+name+'.json</h3><table><tr>'+''.join(f'<th>{k}</th>' for k in rows[0])+'</tr>'
        for row in rows:
            html+='<tr>'+''.join('<td>'+escape(str(v) if v is not None else 'NULL')+'</td>' for v in row.values())+'</tr>'
        html += '</table>'
    html+='</section>'
(root/'index.html').write_text(html,encoding='utf8')
