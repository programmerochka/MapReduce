"""Local PySpark + Iceberg. Run through run.ps1."""
import sys
import json
from pathlib import Path
from itertools import combinations
from pyspark.sql import SparkSession, functions as F
from jobs.mapper import COLUMNS, in_segment, skills_of, salary_net, encode_skill

spark = (SparkSession.builder.appName("Vacancies1C")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.lake.type", "hadoop")
         .config("spark.sql.catalog.lake.warehouse", "file:///lab/tools/warehouse")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
sql = spark.sql
sql("CREATE NAMESPACE IF NOT EXISTS lake.hh")
out = Path('/lab/results')


def save(name, df):
    rows = [r.asDict() for r in df.collect()]
    (out / (name+'.json')).write_text(json.dumps(rows, ensure_ascii=False, default=str, indent=2))
    print(name, rows[:3], flush=True)
    return rows


def prepare():
    raw = (spark.read.options(header=True, escape='"', mode='FAILFAST', inferSchema=False)
           .csv('/input.csv'))
    assert raw.columns == COLUMNS and all(t == 'string' for _, t in raw.dtypes)
    raw.createOrReplaceTempView("raw")
    sql("""CREATE TABLE lake.hh.bronze USING iceberg
        TBLPROPERTIES ('write.format.default'='parquet') AS SELECT * FROM raw""")
    save('bronze',sql("""SELECT file_format, count(*) files, sum(record_count) vacancies,
        sum(file_size_in_bytes) bytes FROM lake.hh.bronze.files GROUP BY file_format"""))
    save('schema',sql("DESCRIBE lake.hh.bronze"))
    segment = F.udf(lambda n,r: in_segment(dict(name=n,role=r)), 'boolean')
    skills = F.udf(lambda s: skills_of(dict(key_skills=s)), 'array<string>')
    net = F.udf(lambda a,b,c,g: salary_net(dict(salary_from=a,salary_to=b,currency=c,gross=g)), 'double')
    silver = (spark.table("lake.hh.bronze").filter(segment("name","role"))
              .withColumn('skills',skills('key_skills'))
              .withColumn('net',net('salary_from','salary_to','currency','gross'))
              .selectExpr("source","cast(vacancy_id as bigint) vacancy_id","status",
                          "to_date(snapshot_date) snapshot_date","to_date(published_at) published_at",
                          "area","cast(employer_id as bigint) employer_id","name","role","experience",
                          "cast(salary_from as double) salary_from","cast(salary_to as double) salary_to",
                          "currency","cast(gross as boolean) gross","skills","net").cache())
    silver.createOrReplaceTempView("clean")
    # Без ключа или названия нельзя идентифицировать вакансию и проверить сегмент.
    # Повторный ключ завышает частоты и меняет вес зарплаты в медиане.
    # Пустая или будущая дата указывает на ошибку разбора и нарушает разбиение по месяцам.
    # Пустые элементы, повторы или неверный порядок искажают ключи сочетаний.
    # Крайние суммы могут быть ставкой за иной период. Фиксируем, сохраняем для сверки с ДЗ 3.
    # Зарплата без рублевой нижней границы указывает на ошибку пересчета.
    qa = save('checks',sql("""SELECT count(*) vacancies, count(net) paid,
        count_if(size(skills)>0) skilled, count_if(size(skills)>0 and net is not null) both,
        count_if(vacancy_id is null or coalesce(trim(name),'')='') missing,
        count(*) - count(distinct source,vacancy_id) duplicates,
        count_if(published_at is null or published_at>current_date()) bad_date,
        count_if(skills is null or exists(skills,x -> x is null or trim(x)='')
            or skills<>array_sort(array_distinct(skills))) bad_skills,
        count_if(net not between 10000 and 2000000) extreme,
        count_if(net is not null and (salary_from is null or net<=0 or
            coalesce(upper(trim(currency)),'')<>'RUR')) bad_net
        FROM clean"""))[0]
    assert not any(qa[k] for k in ('missing','bad_date','bad_skills','bad_net'))
    sql("""CREATE TABLE lake.hh.silver USING iceberg PARTITIONED BY (months(published_at))
        AS SELECT * FROM clean""")
    silver.unpersist()
    save('months',sql("""SELECT date_format(published_at,'yyyy-MM') month, count(*) vacancies,
        count(net) paid FROM lake.hh.silver GROUP BY 1 ORDER BY 1"""))
    save('partitions',sql("""SELECT partition.published_at_month month_id, file_count, record_count
        FROM lake.hh.silver.partitions ORDER BY 1"""))


if 'prepare' in sys.argv:
    prepare()
if 'gold' in sys.argv:
    from gold import calculate
    calculate(spark, save)
if __name__ == '__main__':
    spark.stop()

