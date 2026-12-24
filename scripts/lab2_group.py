"""LAB 2 (phần tự viết): AVG(cnt) theo hr và weathersit, lưu JSON và vẽ biểu đồ cột."""
import json
from common import ROOT, spark_session

SQL = {k: f'SELECT {k}, COUNT(*) AS n, ROUND(AVG(cnt),2) AS avg_cnt '
          f'FROM bike_bronze GROUP BY {k} ORDER BY {k}' for k in ('hr', 'weathersit')}

out = ROOT / 'reports' / 'lab2' / 'json'
out.mkdir(parents=True, exist_ok=True)
spark = spark_session('ADM-Lab2-Group')
try:
    spark.read.parquet(str(ROOT / 'lake' / 'bronze')).createOrReplaceTempView('bike_bronze')
    for key, sql in SQL.items():
        print(sql)
        df = spark.sql(sql)
        df.show(24, truncate=False)
        rows = [r.asDict() for r in df.collect()]
        top = max(rows, key=lambda r: r['avg_cnt'])
        print(f"Nhóm {key} có AVG(cnt) lớn nhất: {top[key]} ({top['avg_cnt']})")
        (out / f'lab2_avg_by_{key}.json').write_text(
            json.dumps({'sql': sql, 'rows': rows, 'top': top}, indent=2), encoding='utf-8')
finally:
    spark.stop()
