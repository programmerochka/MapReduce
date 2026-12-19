"""Run with the archive extracted into /lab/tools."""
from main import sql, save, spark

save("archive_history", sql("""SELECT committed_at,snapshot_id,parent_id,operation
    FROM lake.hh.gold.snapshots ORDER BY committed_at"""))
for name, query in [('silver','lake.hh.silver'), ('hw3',"lake.hh.gold VERSION AS OF 'hw3'"),
                    ('main','lake.hh.gold')]:
    if name == 'silver':
        df = sql("SELECT count(*) vacancies, count(net) paid, sum(size(skills)) skills FROM " + query)
    else:
        df = sql(f"""SELECT k, count(*) stacks,sum(vacancies) occurrences,
            count(median_net) medians, sum(median_net) total FROM {query} GROUP BY k ORDER BY k""")
    save('archive_'+name,df)
    df.show(truncate=False)
spark.stop()
