from itertools import combinations
from functools import reduce
from pyspark.sql import functions as F
from jobs.mapper import encode_skill


def make_counts(silver, sizes=(1, 2, 3)):
    @F.udf("array<struct<k:int,stack:string>>")
    def stacks(skills):
        encoded = [encode_skill(s) for s in skills]
        return [(k, "|".join(group)) for k in sizes for group in combinations(encoded, k)]

    counts = (silver.select(F.explode(stacks("skills")).alias("entry"), "net")
              .groupBy("entry.k", "entry.stack")
              .agg(F.count("*").alias("vacancies"), F.count("net").alias("salaries"),
                   F.median("net").alias("exact_median")).cache())
    counts.createOrReplaceTempView("counts")
    return counts

def query(minimum):
    return f"""SELECT k, stack, vacancies, salaries,
        CASE WHEN salaries >= {minimum} THEN exact_median END median_net FROM counts"""



def calculate(spark, save):
    sql = spark.sql
    counts = make_counts(spark.table("lake.hh.silver"))

    sql("CREATE TABLE lake.hh.gold USING iceberg AS " + query(30))
    gold = spark.table("lake.hh.gold")
    ref = reduce(lambda a,b: a.unionByName(b), [
        spark.read.parquet(f"/lab/tools/stacks_{k}.parquet").withColumn("k", F.lit(k))
        .select(*gold.columns) for k in (1,2,3)])
    ref.createOrReplaceTempView("hw3_reference")
    # EXCEPT ALL в обе стороны учитывает NULL и кратность строк.
    diff = gold.exceptAll(ref).unionByName(ref.exceptAll(gold)).cache()
    diff.createOrReplaceTempView("diff")
    save("differences",diff.limit(20))
    checks = save("verification",sql("""SELECT k,count(*) stacks,sum(vacancies) occurrences,
        sum(salaries) paid,sum(median_net) median_sum, max(coalesce(n,0)) differences
        FROM lake.hh.gold LEFT JOIN (SELECT k,count(*) n FROM diff GROUP BY k) USING(k)
        GROUP BY k ORDER BY k"""))
    assert diff.count()==0 and len(checks)==3
    diff.unpersist()
    def top(table):
        return sql(f"""SELECT * FROM (SELECT k,row_number() over
            (partition by k order by vacancies desc,stack) pos,stack,vacancies,salaries,median_net
            FROM {table}) WHERE pos<=10 ORDER BY k,pos""")
    assert save("top",top("lake.hh.gold")) == save("reference_top",top("hw3_reference"))
    first = sql("SELECT snapshot_id FROM lake.hh.gold.snapshots").first()[0]
    sql(f"ALTER TABLE lake.hh.gold CREATE TAG hw3 AS OF VERSION {first}")
    sql("INSERT OVERWRITE lake.hh.gold " + query(10))
    counts.unpersist()
    save("snapshots", sql("""SELECT committed_at,snapshot_id,parent_id,operation,
        summary['total-records'] records FROM lake.hh.gold.snapshots ORDER BY committed_at"""))
    save("refs",sql("SELECT name,type,snapshot_id FROM lake.hh.gold.refs ORDER BY name"))
    sql("""CREATE OR REPLACE TEMP VIEW comparison AS
        SELECT k,stack,a.salaries,a.median_net old_net,b.median_net new_net,
        a.vacancies <=> b.vacancies AND a.salaries <=> b.salaries AS same_counts
        FROM (SELECT * FROM lake.hh.gold VERSION AS OF 'hw3') a
        FULL JOIN lake.hh.gold b USING(k,stack)""")
    rows = save("versions",sql("""SELECT k,count(*) stacks,count(old_net) old_count,
        count(new_net) new_count,count_if(old_net is null and new_net is not null) added,
        count_if(not same_counts or (salaries between 10 and 29 and
        (old_net is not null or new_net is null)) or
        (salaries not between 10 and 29 and not (old_net <=> new_net))) errors
        FROM comparison GROUP BY k ORDER BY k"""))
    assert all(r["errors"]==0 for r in rows)
    save("examples",sql("""SELECT * FROM (SELECT k,stack,salaries,old_net,new_net,
        row_number() over(partition by k order by salaries desc,stack) pos
        FROM comparison WHERE old_net is null and new_net is not null)
        WHERE pos<=3 ORDER BY k,pos"""))

