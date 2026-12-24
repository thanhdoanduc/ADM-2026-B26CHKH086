"""Tạo PDF báo cáo Lab 2: HTML -> PDF bằng Google Chrome headless.
Ảnh Terminal trong shots/ được chèn tự động; chưa có thì dùng log văn bản (ghi rõ là log)."""
import base64, html, io, json, subprocess, tempfile
from PIL import Image, ImageOps
from pathlib import Path

D = Path(__file__).resolve().parent
ROOT = D.parents[1]
NAME, MSV = 'Đoàn Đức Thành', 'B26CHKH086'
J = lambda n: json.loads((D / 'json' / n).read_text(encoding='utf-8'))
b10, b15 = J('lab2_batch_10x.json'), J('lab2_batch_15x.json')
hr, ws = J('lab2_avg_by_hr.json'), J('lab2_avg_by_weathersit.json')
fig_no = tab_no = 0
missing = []
vn = lambda x: f'{x:,}'.replace(',', '.') if isinstance(x, int) else str(x).replace('.', ',')

def table(title, head, rows):
    global tab_no; tab_no += 1
    tr = ''.join('<tr>' + ''.join(f'<td>{html.escape(str(c))}</td>' for c in r) + '</tr>' for r in rows)
    return (f'<p class="cap">Bảng {tab_no}. {title}</p><table><tr>'
            + ''.join(f'<th>{h}</th>' for h in head) + f'</tr>{tr}</table>')

def img(path, title, note):
    global fig_no; fig_no += 1
    raw = path.read_bytes()
    if path.parent.name == 'shots':
        im = Image.open(path).convert('RGB'); im = im.crop((0, 92, im.width, im.height))
        box = ImageOps.invert(im.convert('L')).point(lambda v: 255 if v > 80 else 0).getbbox()
        buf = io.BytesIO(); im.crop((0, 0, min(im.width, box[2] + 20), min(im.height, box[3] + 14))).save(buf, 'PNG'); raw = buf.getvalue()
    data = base64.b64encode(raw).decode()
    return (f'<figure><img src="data:image/png;base64,{data}"><p class="cap">Hình {fig_no}. {title}</p>'
            f'<p class="note">{note}</p></figure>')

def shot(name, title, note, log=None):
    """Ảnh thật nếu có, nếu không thì trích log."""
    global fig_no
    p = D / 'shots' / f'{name}.png'
    if p.exists():
        return img(p, title, note)
    missing.append(name)
    if log is None:
        return f'<p class="todo">[Còn thiếu ảnh chụp {name}.png: {title}]</p>'
    fig_no += 1
    return (f'<pre>{html.escape(log.strip())}</pre><p class="cap">Hình {fig_no}. {title} (log văn bản, chưa phải ảnh chụp)</p>'
            f'<p class="note">{note}</p>')

ev = lambda n: (D / 'evidence' / n).read_text(encoding='utf-8')
grep = lambda n, *k: '\n'.join(l for l in ev(n).splitlines() if any(x in l for x in k))
head_csv = ''.join((ROOT / 'data/raw/hour.csv').open(encoding='utf-8').readlines()[:4])
tree = '\n'.join(sorted(str(p.relative_to(ROOT)) for p in (ROOT / 'lake/bronze').glob('yr=*/mnth=*')))
tree_short = '\n'.join(tree.splitlines()[:4] + ['... (tổng 24 thư mục yr=*/mnth=*)'])
C = lambda s: f'<pre>{html.escape(s)}</pre>'

body = f'''<h1>BÁO CÁO LAB 02 — THU THẬP, LƯU TRỮ VÀ STREAMING LOCAL</h1>
<h2>1. Thông tin sinh viên và mục tiêu</h2>
{table('Thông tin sinh viên', ['Mục','Nội dung'], [('Họ và tên',NAME),('Mã học viên',MSV),('Học phần','Khai phá dữ liệu nâng cao (Thạc sĩ)'),('Ngày thực hiện','24/12/2026')])}
<p>Mục tiêu: nạp CSV vào Bronze Parquet phân vùng theo yr, mnth; truy vấn Spark SQL; chạy Spark Structured Streaming từ thư mục JSON; hiểu micro-batch, checkpoint và phân biệt dữ liệu nhân bản với dữ liệu lớn thật.</p>
<h2>2. Môi trường, input và nguồn dữ liệu</h2>
{table('Môi trường chạy', ['Thành phần','Giá trị'], [('Máy','macOS, Apple M1, 8 GB RAM'),('Java','OpenJDK 17.0.20.1'),('Python','3.10.6 (đề khuyên 3.11)'),('PySpark','3.5.10, local[2]')])}
<p><b>Dữ liệu là dữ liệu mô phỏng</b>, do scripts/generate_data.py tạo (seed 2026, {vn(b10['source_rows'])} dòng, 2011–2012), không phải quan sát thật. Schema theo UCI Bike Sharing (Fanaee-T, 2013, DOI 10.24432/C5W894; bộ dữ liệu thật có giấy phép CC BY 4.0). Gói starter không nêu giấy phép riêng cho dữ liệu mô phỏng.</p>
{shot('01_input','Tệp đầu vào data/raw/hour.csv','CSV có dòng tiêu đề 17 cột; mỗi dòng là một giờ.', head_csv)}
<h2>3. Quy trình và mã trọng tâm</h2>
<h3>3.1. Batch ingestion</h3>
<p>lab2_batch.py đọc CSV, tạo event_ts, kiểm tra timestamp rỗng, ghi Parquet và đọc lại để đối soát.</p>
{C("""df = spark.read.option('header',True).option('inferSchema',True).csv(source)
df = df.withColumn('event_ts', F.to_timestamp(...))
df.repartition(2).write.mode('overwrite').partitionBy('yr','mnth').parquet(bronze)
confirm = spark.read.parquet(bronze).count()          # đối chiếu với df.count()
scaled = df.crossJoin(spark.range(0,REPLICAS).toDF('replica'))""")}
<p>partitionBy(yr, mnth) lưu mỗi cặp năm–tháng vào một thư mục riêng. Truy vấn lọc theo hai cột này chỉ cần đọc thư mục khớp điều kiện.</p>
<h3>3.2. Streaming</h3>
{C("""stream = spark.readStream.schema(schema).option('maxFilesPerTrigger', MAX_FILES).json(inbox)
query = stream.writeStream.format('parquet').option('path', outbox)
        .option('checkpointLocation', checkpoint).trigger(processingTime='2 seconds').start()""")}
<p>Producer ghi 4 file JSON, mỗi file 30 sự kiện; file được ghi tạm rồi đổi tên để luồng không đọc file dở dang. Đây là mô phỏng nguồn gần thời gian thực, không phải Kafka.</p>
<h2>4. Kết quả</h2>
<h3>4.1. Nạp và đối soát (10× và 15×)</h3>
<div class="row">{shot('02_batch10','Chạy lab2_batch.py (10×) và schema','Số dòng nguồn bằng số dòng Bronze; schema gồm 17 cột gốc và event_ts.', ev('02_batch10.txt').split('"source_columns"')[0])}{shot('10_batch15','Chạy lab2_batch.py với REPLICAS=15',f"{vn(b15['scale_demo_rows'])} dòng.", ev('07_batch15.txt').split('"source_columns"')[0])}</div>
{table('Đối soát số dòng và dung lượng', ['Chỉ tiêu','Số dòng','Dung lượng Parquet (MB)'], [('source_rows',vn(b10['source_rows']),'—'),('bronze_rows',vn(b10['bronze_rows']),'—'),('scale_demo 10×',vn(b10['scale_demo_rows']),vn(b10['scale_demo_mb'])),('scale_demo 15×',vn(b15['scale_demo_rows']),vn(b15['scale_demo_mb']))])}
<p class="note">Bronze khớp nguồn; scale_demo đúng bằng 10 và 15 lần nguồn. Dung lượng là tổng các tệp .parquet.</p>
{shot('03_bronze_tree','Cây thư mục lake/bronze','Hai năm × 12 tháng cho 24 phân vùng.', tree_short)}
<h3>4.2. Spark SQL và partition pruning</h3>
{shot('04_query','AVG(cnt) theo yr, mnth và physical plan','Trung bình năm 2012 cao hơn 2011, đúng với số hạng drift trong mã sinh dữ liệu.', grep('03_query.txt','|0  |6','|1  |6','PartitionFilters'))}
<p>Dòng PartitionFilters chứa (yr = 0) và (mnth = 1): Spark loại các phân vùng khác ngay khi liệt kê tệp, nên giảm lượng dữ liệu phải đọc.</p>
<h3>4.3. Truy vấn tự chỉnh sửa theo giờ và thời tiết</h3>
{C(hr['sql'].replace(' FROM', chr(10)+'FROM') + ';')}
{shot('05_group_hr','Chạy lab2_group.py','Kết quả in trực tiếp từ Spark SQL.', grep('06_group.txt','SELECT hr','|17 ','Nhóm'))}
{img(D/'figures/avg_by_hr.png','AVG(cnt) theo giờ (lượt/giờ)',f"Cao nhất lúc {hr['top']['hr']}h ({vn(hr['top']['avg_cnt'])}); ba đỉnh 7–8h và 17–18h ứng với giờ đi làm trong công thức sinh dữ liệu.".replace('ba đỉnh','các đỉnh'))}
{table('AVG(cnt) theo giờ', ['hr','AVG','hr','AVG','hr','AVG','hr','AVG'], [sum([[hr['rows'][i+k]['hr'], vn(hr['rows'][i+k]['avg_cnt'])] for k in (0,6,12,18)], []) for i in range(6)])}
{table('AVG(cnt) theo weathersit', ['weathersit','Số dòng','AVG(cnt)'], [(r['weathersit'],vn(r['n']),vn(r['avg_cnt'])) for r in ws['rows']])}
<p class="note">Nhóm weathersit = 1 cao nhất ({vn(ws['top']['avg_cnt'])}); trung bình giảm khi mã thời tiết tăng. Quy luật này do bộ sinh dữ liệu đặt ra, không phải phát hiện về người dùng thật.</p>
<h3>4.4. Streaming và checkpoint (maxFilesPerTrigger = 1 và 2)</h3>
<div class="row">{shot('06_stream_max1','Streaming với maxFilesPerTrigger = 1','4 micro-batch, mỗi batch 1 file; nhận đủ 120/120 sự kiện.', grep('04_stream1.txt','Đã phát','Micro-batch','received_events'))}{shot('07_stream_max2','maxFilesPerTrigger = 2, phát cách nhau 2,5 s','Vẫn mỗi batch 1 file vì file đến chậm hơn chu kỳ trigger 2 s.', grep('05_stream2.txt','Micro-batch','received_events'))}</div>
{shot('09_files','4 file JSON, thư mục checkpoint và kết quả','Mỗi file 30 dòng; checkpoint có offsets và commits.', '\n'.join(f'{sum(1 for _ in f.open())} {f.relative_to(ROOT)}' for f in sorted((ROOT/'stream/inbox').glob('*.json'))) + '\n\nstream/checkpoint: ' + ', '.join(sorted(x.name for x in (ROOT/'stream/checkpoint').iterdir() if not x.name.startswith('.'))))}
<h2>5. Thay đổi cá nhân, lỗi và cách xử lý</h2>
<h3>5.1. maxFilesPerTrigger từ 1 thành 2</h3>
<p>Dự đoán: tối đa 2 file mỗi trigger.</p>
{shot('08_stream_burst','maxFilesPerTrigger = 2, phát dồn (EMIT_DELAY=0)','Khi file tồn đọng, mỗi batch nhận đúng 2 file (60 sự kiện).', grep('05b_stream2_burst.txt','Micro-batch','received_events'))}
{table('So sánh cấu hình streaming', ['maxFilesPerTrigger','Khoảng phát (s)','File mỗi batch','Tổng sự kiện'], [(1,'2,5','1, 1, 1, 1',120),(2,'2,5','1, 1, 1, 1',120),(2,'0','2, 2',120)])}
<h3>5.2. Tăng bản sao 10× lên 15×</h3>
<p>Dữ liệu nhân bản không thêm thông tin mới và chạy trên một máy, nên không đủ để đánh giá hiệu năng Spark cluster thực.</p>
<h3>5.3. Batch và streaming</h3>
<p>(1) Batch xử lý tập hữu hạn đã có rồi kết thúc; streaming xử lý dữ liệu đến liên tục theo micro-batch cho tới khi dừng. (2) Batch ở đây ghi đè toàn bộ đầu ra; streaming chỉ ghi thêm phần mới và phải theo dõi tệp đã xử lý.</p>
<p><b>Checkpoint</b> lưu offset và batch đã commit, giúp job khởi động lại tiếp tục từ chỗ dở mà không xử lý lại tệp đã commit. lab2_stream.py xóa checkpoint mỗi lần chạy để demo tái lập, nên <b>bài này chưa kiểm thử restart</b>.</p>
<h3>5.4. Lỗi và hạn chế</h3>
{table('Vấn đề gặp phải', ['Vấn đề','Nguyên nhân','Cách xử lý'], [('maxFilesPerTrigger=2 nhưng mỗi batch vẫn 1 file','Producer phát chậm hơn trigger','Thêm EMIT_DELAY=0 để phát dồn và kiểm chứng'),('Bảng kỳ vọng scale_demo = 10× không đúng khi chạy 15×','Đề yêu cầu tăng bản sao','Lưu JSON riêng cho 10× và 15×')])}
<p>Hạn chế: một máy, dữ liệu mô phỏng, 120 sự kiện, không đo độ trễ. Chưa làm phần mở rộng E1, E2.</p>
<h2>6. Mở rộng E1/E2</h2><p>Không thực hiện.</p>
<h2>7. Kết luận, tài liệu tham khảo, khai báo AI</h2>
<p>Pipeline batch giữ nguyên số dòng khi chuyển CSV sang Parquet; truy vấn có điều kiện trên yr, mnth dùng được partition pruning; streaming nhận đủ 120 sự kiện.</p>
<p><b>Mã có sẵn:</b> lab2_batch.py, lab2_query.py, lab2_stream.py, common.py, generate_data.py (starter). <b>Phần do AI viết hoặc sửa theo yêu cầu của sinh viên:</b> tùy chọn REPLICAS, MAX_FILES, EMIT_DELAY và log micro-batch; lab2_group.py; chart.py; build_report.py. AI cũng chạy các lệnh trong khung Terminal của ứng dụng Claude, chụp ảnh màn hình (dòng lệnh hiển thị qua hàm bọc claude_run), thu kết quả và soạn thảo báo cáo.</p>
<p>Tài liệu: Fanaee-T, H. (2013). Bike Sharing [Dataset]. UCI Machine Learning Repository. DOI: 10.24432/C5W894. Apache Spark 3.5.10, Structured Streaming Programming Guide.</p>
<p><b>Repository:</b> https://github.com/thanhdoanduc/ADM-2026-{MSV} — <b>Tag:</b> lab02 — <b>Commit:</b> d881fef643416ab695f113036bfedffaca8dbe45</p>'''

css = '''@page{size:A4;margin:15mm} body{font:11pt/1.3 "Times New Roman",serif} h1{font-size:16pt;text-align:center}
h2{font-size:13.5pt;margin:12px 0 6px} h3{font-size:12pt;margin:10px 0 4px} h2,h3,.cap{break-after:avoid}
table{border-collapse:collapse;width:100%;break-inside:avoid} td,th{border:1px solid #555;padding:2px 6px;text-align:left}
pre{font:8.5pt Menlo,monospace;background:#f3f3f3;padding:6px;white-space:pre-wrap;break-inside:avoid}
figure{margin:6px 0;break-inside:avoid;text-align:center} img{max-width:calc(100% - 14px);max-height:72mm;border:1.5px solid #555;border-radius:8px;padding:5px;background:#fff}
.cap{font-weight:bold;text-align:center;margin:4px 0} .note{font-style:italic;margin:2px 0 8px} .todo{background:#fff2a8} .row{display:flex;gap:8px;align-items:flex-start;break-inside:avoid} .row figure{flex:1;min-width:0} .row img{max-height:95mm}'''
out = D / f'ADM_{MSV}_Lab02.pdf'
with tempfile.TemporaryDirectory() as t:
    page = Path(t) / 'r.html'
    page.write_text(f'<!DOCTYPE html><meta charset="utf-8"><style>{css}</style>{body}', encoding='utf-8')
    subprocess.run(['/Applications/Google Chrome.app/Contents/MacOS/Google Chrome', '--headless', '--disable-gpu',
                    f'--user-data-dir={t}/profile', '--no-pdf-header-footer', f'--print-to-pdf={out}', page.as_uri()],
                   check=True, capture_output=True, timeout=90)
print(out, '| thiếu ảnh:', missing)
