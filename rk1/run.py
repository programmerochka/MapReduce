import json, io, contextlib, sys, os
from pathlib import Path
nb = json.loads(Path("pairs.ipynb").read_text(encoding="utf-8-sig"))
i = 0
for cell in nb["cells"]:
    if cell["cell_type"] != "code":
        continue
    i += 1
    capture = io.StringIO()
    with contextlib.redirect_stdout(capture):
        exec("".join(cell["source"]), globals())
    output = capture.getvalue()
    print(output, flush=True)
    cell.update(execution_count=i, outputs=[dict(output_type="stream", name="stdout", text=output.splitlines(True))] if output else [])
Path("pairs.ipynb").write_text(json.dumps(nb, ensure_ascii=False, indent=1), encoding="utf8")
Path("plan.txt").write_text(plan, encoding="utf8")
if "--live" in sys.argv:
    input("Spark UI: http://localhost:4040/jobs/   Enter to stop ")
spark.stop()
tmp.cleanup()
