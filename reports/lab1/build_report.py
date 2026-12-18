import json, textwrap
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
from docx import Document
from docx.shared import Pt, Cm
from docx.enum.text import WD_ALIGN_PARAGRAPH

R = Path(__file__).parent
E = R / "evidence"
FIG = R / "figures"; FIG.mkdir(exist_ok=True)
NAME, MSV = "Đoàn Đức Thành", "B26CHKH086"
MONO = "/System/Library/Fonts/Menlo.ttc"
UNI = "/System/Library/Fonts/Supplemental/Arial Unicode.ttf"

def render(txt_path, out, cmd_lines=None, fs=15, maxlines=None, cut=None):
    lines = [l.rstrip("\r").expandtabs(4) for l in Path(txt_path).read_text(encoding="utf-8").splitlines()]
    if cut: lines = [l for l in lines if cut not in l]
    out_lines = []
    for l in lines:
        if l.startswith("$ "):
            out_lines.append(("cmd", f"{MSV} ADM_Labs % {l[2:]}"))
        else:
            out_lines.append(("out", l))
    font = ImageFont.truetype(MONO, fs); tfont = ImageFont.truetype(UNI, 14)
    cw = font.getlength("M"); lh = fs + 5
    w = int(max(len(t) for _, t in out_lines) * cw + 40); w = max(w, 760)
    h = lh * len(out_lines) + 70
    im = Image.new("RGB", (w, h), (30, 30, 30)); d = ImageDraw.Draw(im)
    d.rectangle([0, 0, w, 34], fill=(60, 60, 60))
    for i, c in enumerate([(255, 95, 86), (255, 189, 46), (39, 201, 63)]):
        d.ellipse([14 + i * 22, 11, 26 + i * 22, 23], fill=c)
    d.text((w // 2 - 190, 8), f"{NAME} · {MSV} — Terminal — ADM_Labs", font=tfont, fill=(220, 220, 220))
    y = 48
    for kind, t in out_lines:
        d.text((16, y), t, font=font, fill=(120, 220, 120) if kind == "cmd" else (225, 225, 225)); y += lh
    im.save(out)
    return out

RS = R / "figures_real"
imgs = {"versions": RS/"s1_versions.png", "input": RS/"s2_input.png", "smoke5": RS/"s3_smoke5.png",
        "change": RS/"s4_change10.png", "schema": RS/"s5a_schema.png", "show": RS/"s5b_show.png", "stats": RS/"s5c_stats.png"}
# sơ đồ pipeline
fig, ax = plt.subplots(figsize=(11, 2.4)); ax.axis("off")
steps = ["Input\n(hour.csv)", "Spark\n(local[2])", "Parquet\n(Bronze)", "Silver\n(làm sạch)", "Machine\nLearning", "Metrics"]
labs = ["Lab 1–2", "Lab 1–2", "Lab 2", "Lab 3", "Lab 4", "Lab 4"]
for i, (s, l) in enumerate(zip(steps, labs)):
    x = i * 1.75
    ax.add_patch(FancyBboxPatch((x, 0.3), 1.4, 1.1, boxstyle="round,pad=0.05", fc="#dbeafe", ec="#1d4ed8"))
    ax.text(x + 0.7, 0.85, s, ha="center", va="center", fontsize=10)
    ax.text(x + 0.7, 0.12, l, ha="center", va="center", fontsize=8, color="gray")
    if i < len(steps) - 1: ax.annotate("", xy=(x + 1.75, 0.85), xytext=(x + 1.45, 0.85), arrowprops=dict(arrowstyle="->"))
ax.set_xlim(-0.2, 10.5); ax.set_ylim(0, 1.6)
fig.savefig(FIG / "fig9_pipeline.png", dpi=150, bbox_inches="tight"); plt.close(fig)

# ---- báo cáo Word
d = Document()
st = d.styles["Normal"]; st.font.name = "Times New Roman"; st.font.size = Pt(12)
for s in d.sections: s.left_margin = s.right_margin = Cm(2); s.top_margin = s.bottom_margin = Cm(2)
cnt = {"fig": 0, "tab": 0}
def H(t, l=1): d.add_heading(t, l)
def P(t="", b=False, i=False):
    p = d.add_paragraph(); r = p.add_run(t); r.bold = b; r.italic = i; return p
def BL(t): d.add_paragraph(t, style="List Bullet")
def NL(t): d.add_paragraph(t, style="List Number")
def FIGURE(path, cap, note, width=16):
    cnt["fig"] += 1
    d.add_picture(str(path), width=Cm(width)); d.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER
    p = P(f"Hình {cnt['fig']}. {cap}", b=True); p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    P(note, i=True)
def TABLE(rows, header, cap):
    cnt["tab"] += 1
    P(f"Bảng {cnt['tab']}. {cap}", b=True)
    t = d.add_table(rows=1, cols=len(header)); t.style = "Table Grid"
    for c, h in zip(t.rows[0].cells, header):
        c.text = ""; c.paragraphs[0].add_run(h).bold = True
    for r in rows:
        cs = t.add_row().cells
        for c, v in zip(cs, r): c.text = str(v)
    P()
def CODE(t):
    p = d.add_paragraph(); r = p.add_run(t); r.font.name = "Menlo"; r.font.size = Pt(9)

d.add_heading("BÁO CÁO LAB 01 — THIẾT LẬP SPARK LOCAL VÀ KHẢO SÁT DỮ LIỆU", 0)
H("1. Thông tin sinh viên và mục tiêu")
TABLE([("Họ và tên", NAME), ("Mã học viên", MSV), ("Học phần", "Khai phá dữ liệu nâng cao (Thạc sĩ)"), ("Ngày thực hiện", "19/12/2026")], ["Mục", "Nội dung"], "Thông tin sinh viên")
P("Mục tiêu: cài đặt môi trường Spark local[2], chạy smoke test, thực hiện một thay đổi có kiểm chứng và khảo sát sơ bộ tập dữ liệu Bike Sharing (không dùng cloud).")

H("2. Môi trường, input và nguồn dữ liệu")
TABLE([("Hệ điều hành", "macOS 26.6.2 (Apple M1)"), ("CPU / RAM", "8 nhân (4P + 4E) / 8 GB"), ("Ổ đĩa trống", "≈ 28 GB"),
       ("Java", "OpenJDK 17.0.20.1 (Homebrew)"), ("JAVA_HOME", "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"),
       ("Python", "3.10.6 (đề yêu cầu 3.11; máy chưa có 3.11 nên dùng 3.10 — tương thích PySpark 3.5)"), ("PySpark", "3.5.10"),
       ("Thư viện", "numpy 1.26.4, pandas 2.2.3, scikit-learn 1.5.2"), ("Thời gian cài đặt", "Tải và cài thư viện pip ≈ 1 phút; toàn bộ thiết lập môi trường ≈ vài phút")],
      ["Thành phần", "Giá trị"], "Cấu hình máy và phiên bản phần mềm")
FIGURE(imgs["versions"], "Kiểm tra phiên bản Python, Java, JAVA_HOME và PySpark (ảnh chụp Terminal thật)", "Python 3.10.6, Java 17 (JAVA_HOME trỏ JDK 17), PySpark 3.5.10 đều sẵn sàng.")
P("Nguồn dữ liệu: phương án A — hour.csv synthetic có sẵn trong Starter (seed 2026, 17.544 dòng, 2011–2012), tạo bằng scripts/generate_data.py. Dữ liệu mô phỏng, không phải quan sát thực tế nên không suy rộng thành kết luận về hành vi người dùng thật. Ghi chú nguồn nằm trong data/PROVENANCE.md (UCI Bike Sharing: Fanaee-T, 2013, DOI 10.24432/C5W894, CC BY 4.0, nếu thay bằng dữ liệu thật).")
FIGURE(imgs["input"], "Kiểm tra tệp đầu vào data/raw/hour.csv", "Tệp 1,26 MB, có dòng tiêu đề 17 cột và các dòng dữ liệu đầu tiên.")

H("3. Quy trình và mã trọng tâm")
P("Smoke test: scripts/lab1_smoke.py tạo DataFrame 10.000 dòng bằng spark.range, thêm cột group_id = id % 5, nhóm theo group_id và đếm.", False)
FIGURE(imgs["smoke5"], "Kết quả lab1_smoke.py (mặc định, 5 nhóm × 2.000)", "master = local[2], rows = 10000, 5 nhóm, mỗi nhóm count = 2000; đúng kỳ vọng.", 12)
P("Mã trọng tâm (scripts/lab1_smoke.py, dòng 8–14):", b=True)
CODE("""8   spark = spark_session('ADM-Lab1-Smoke')          # tạo SparkSession, master local[2] (common.py)
10  df = spark.range(0, 10000).withColumn('group_id', (F.col('id') % 5))   # transformation
11  summary = [... for r in df.groupBy('group_id').count().orderBy('group_id').collect()]  # groupBy: transformation; collect: action
13  'rows': df.count()                                # action
21  spark.stop()                                      # giải phóng tài nguyên""")
BL("SparkSession: điểm vào để dùng DataFrame API; master local[2] chạy 2 luồng trong một JVM trên máy cá nhân.")
BL("spark.range, withColumn, groupBy, orderBy là transformation (lazy): chỉ xây kế hoạch thực thi, chưa chạy.")
BL("count() và collect() là action: buộc Spark thực thi toàn bộ kế hoạch và trả kết quả về driver, vì vậy tính toán chỉ diễn ra tại các lệnh này.")

H("4. Thay đổi cá nhân có kiểm chứng")
P("Đổi số nhóm từ 5 thành 10 (cột group_id = id % 10), sửa dòng kiểm tra cuối thành 10 nhóm và kỳ vọng 1.000 bản ghi/nhóm; chạy lại, sau đó khôi phục mã mặc định.")
FIGURE(imgs["change"], "Thay đổi lab1_smoke.py (diff), chạy lại 10 nhóm × 1.000 và khôi phục mã mặc định", "Chỉ sửa 3 dòng (phép chia dư, số nhóm, giá trị kỳ vọng); Spark chạy lại thành công, 10 nhóm × 1.000, tổng 10.000 dòng không đổi; cuối cùng diff = OK nghĩa là đã khôi phục mã gốc.", 17)
TABLE([("Số nhóm", "5", "10"), ("Điều kiện group_id", "id % 5", "id % 10"), ("Số bản ghi mỗi nhóm", "2.000", "1.000"), ("Tổng số dòng", "10.000", "10.000"), ("Số partition", "2", "2"), ("Kết quả assert", "Đạt", "Đạt")],
      ["Chỉ tiêu", "Trước (mặc định)", "Sau (thay đổi)"], "So sánh trước/sau thay đổi")
P("Sau khi kiểm chứng, đã khôi phục mã mặc định và chạy lại: kết quả trở về 5 nhóm × 2.000 (tệp reports/lab1_environment.json). Hai JSON gốc được lưu ở reports/lab1/lab1_environment_5groups.json và lab1_environment_10groups.json.")

H("5. Khảo sát sơ bộ Bike Sharing Dataset")
P("Bài toán: dự báo nhu cầu thuê xe đạp theo giờ (biến mục tiêu cnt) bằng Spark. Lab 1 chỉ khảo sát; chưa làm sạch, lưu Parquet hay huấn luyện.")
TABLE([("instant","Số nguyên / ID","Mã bản ghi"),("dteday","Ngày","Ngày quan sát"),("season","Phân loại","Mùa (1–4)"),("yr","Nhị phân","0: 2011; 1: 2012"),
       ("mnth","Số nguyên","Tháng (1–12)"),("hr","Số nguyên","Giờ (0–23)"),("holiday","Nhị phân","Ngày lễ: 0/1"),("weekday","Phân loại","Ngày trong tuần (0–6)"),
       ("workingday","Nhị phân","Ngày làm việc: 0/1"),("weathersit","Phân loại","Mức điều kiện thời tiết"),("temp","Số thực","Nhiệt độ chuẩn hóa"),
       ("atemp","Số thực","Nhiệt độ cảm nhận chuẩn hóa"),("hum","Số thực","Độ ẩm chuẩn hóa"),("windspeed","Số thực","Tốc độ gió chuẩn hóa"),
       ("casual","Số nguyên","Lượt thuê không đăng ký"),("registered","Số nguyên","Lượt thuê đăng ký"),("cnt","Số nguyên / mục tiêu","Tổng lượt thuê trong giờ")],
      ["Thuộc tính", "Loại / vai trò", "Ý nghĩa"], "Từ điển dữ liệu 17 thuộc tính")
FIGURE(imgs["schema"], "printSchema() của hour.csv", "Spark suy luận 17 cột: dteday kiểu date, 4 cột thời tiết kiểu double, các cột còn lại kiểu integer.", 14)
FIGURE(imgs["show"], "10 dòng mẫu df.show(10, truncate=False)", "Dữ liệu bắt đầu từ 01/01/2011, hr từ 0 đến 9; cnt = casual + registered ở mọi dòng (ví dụ 16 + 20 = 36).", 17)
FIGURE(imgs["stats"], "Số dòng, số cột và thống kê mô tả (temp, hum, windspeed, cnt)", "17.544 dòng × 17 cột, khớp số dòng kỳ vọng của dữ liệu synthetic.", 15)
TABLE([("temp","17544","0,4992","0,2210","0,0192","0,9951"),("hum","17544","0,5994","0,1483","0,0000","1,0000"),("windspeed","17544","0,2504","0,0897","0,0000","0,5956"),("cnt","17544","143,09","77,16","1","388")],
      ["Biến", "count", "mean", "stddev", "min", "max"], "Thống kê mô tả 4 thuộc tính")
P("Nhận xét: temp, hum, windspeed đã chuẩn hóa về [0,1] và trung bình gần giữa khoảng (temp ≈ 0,50; hum ≈ 0,60), windspeed thấp hơn (≈ 0,25, max 0,60). cnt trung bình ≈ 143 lượt/giờ, độ lệch chuẩn ≈ 77, dao động 1–388, tức biến thiên khá lớn giữa các giờ. Có giá trị hum = 0 và windspeed = 0 cần xem xét ở bước làm sạch (Lab 3).")
P("Biến mục tiêu và Data Leakage:", b=True)
P("Biến mục tiêu là cnt. Vì cnt = casual + registered nên nếu đưa casual hoặc registered của đúng giờ cần dự báo vào đầu vào thì mô hình biết trực tiếp đáp án (Data Leakage), cho độ chính xác cao giả tạo nhưng không dùng được khi triển khai thật. instant chỉ là mã định danh nên không mặc định dùng làm đặc trưng.")

H("6. Bài tập ngắn sau thực hành")
NL("local[2] chỉ là chế độ chạy trong một JVM trên một máy, dùng 2 luồng (2 core) để xử lý song song. Không có node worker nào trên máy khác, không có cluster manager và truyền thông mạng, nên không phải cluster nhiều máy.")
NL("Sơ đồ input → Spark → Parquet → Silver → Machine Learning → Metrics (Hình bên dưới).")
FIGURE(FIG / "fig9_pipeline.png", "Sơ đồ pipeline 4 Lab", "Lab 1 thiết lập môi trường và khảo sát; Lab 2 nạp CSV và lưu Bronze Parquet; Lab 3 làm sạch tạo Silver; Lab 4 huấn luyện và đánh giá.", 16)
NL("Lazy evaluation: Spark không thực thi ngay khi gọi transformation mà chỉ ghi lại kế hoạch; chỉ khi gặp action mới thực thi, nhờ đó tối ưu được cả chuỗi. Ví dụ transformation: withColumn (hoặc groupBy); ví dụ action: count (hoặc collect).")
NL("Phiên bản: Java 17.0.20.1, Python 3.10.6, PySpark 3.5.10; RAM 8 GB; hệ điều hành macOS 26.6.2; thời gian cài đặt pip ≈ 1 phút (toàn bộ thiết lập vài phút).")
NL("Biến mục tiêu: cnt. Đặc trưng tiềm năng: hr, workingday, temp, hum, weathersit (ngoài ra season, mnth, weekday, holiday, windspeed). casual/registered gây leakage vì cnt = casual + registered, chúng tiết lộ trực tiếp biến mục tiêu của chính giờ đó.")

H("7. Lỗi gặp phải và cách xử lý")
TABLE([("PermissionError: Operation not permitted khi PySpark mở kết nối py4j tới JVM", "Môi trường chạy lệnh (sandbox) chặn socket localhost", "Chạy lệnh ngoài sandbox; Spark chạy bình thường"),
       ("python3.11 chưa có trên máy", "Máy chỉ có Python 3.10/3.14", "Dùng Python 3.10 (tương thích PySpark 3.5.10), ghi rõ trong báo cáo")],
      ["Lỗi / vấn đề", "Nguyên nhân", "Cách xử lý"], "Nhật ký lỗi và cách xử lý")

H("8. Kết luận, khai báo AI và lưu ý")
P("Đã hoàn thành các bước 1–6 của Lab 1: môi trường Spark local[2] hoạt động, smoke test cho kết quả đúng (5 × 2.000), thay đổi 10 nhóm cho kết quả 10 × 1.000 và khảo sát 17.544 dòng × 17 cột của Bike Sharing (synthetic). Chưa thực hiện phần mở rộng E1, E2 (không bắt buộc).")
P("Khai báo AI: phần mã có sẵn là các script trong Starter; scripts/lab1_explore.py chép đúng mã trong đề; AI hỗ trợ chạy lệnh, thu kết quả và soạn báo cáo. Sinh viên cần đọc hiểu và có thể giải thích lại mã khi được hỏi.")
P("URL kho GitHub: https://github.com/thanhdoanduc/ADM-2026-B26CHKH086 — Tag: lab01 — Mã commit: e5d0df8947eaadc0f25a9cfe5c3335dc9ff858ac", b=True)
P("Tài liệu tham khảo: Fanaee-T, H. (2013). Bike Sharing [Dataset]. UCI Machine Learning Repository. DOI: 10.24432/C5W894.")
out = R / f"ADM_{MSV}_Lab01.docx"
d.save(out); print(out)
