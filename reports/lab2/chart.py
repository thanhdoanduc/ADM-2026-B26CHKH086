"""Vẽ biểu đồ cột AVG(cnt) từ JSON do scripts/lab2_group.py sinh ra (cần Pillow)."""
import json
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont

D = Path(__file__).resolve().parent
F = lambda s: ImageFont.truetype('/System/Library/Fonts/Supplemental/Arial.ttf', s)
TITLES = {'hr': 'Lượt thuê trung bình theo giờ (dữ liệu mô phỏng)',
          'weathersit': 'Lượt thuê trung bình theo thời tiết (dữ liệu mô phỏng)'}
for key, title in TITLES.items():
    data = json.loads((D / 'json' / f'lab2_avg_by_{key}.json').read_text())
    rows, top = data['rows'], data['top']
    im = Image.new('RGB', (1400, 700), 'white'); g = ImageDraw.Draw(im)
    g.text((700, 35), title, fill='black', font=F(28), anchor='mm')
    g.text((80, 75), 'AVG(cnt), lượt/giờ', fill='black', font=F(18), anchor='lm')
    ymax = (int(max(r['avg_cnt'] for r in rows) // 50) + 1) * 50
    for v in range(0, ymax + 1, 50):
        y = 620 - v / ymax * 520
        g.line((80, y, 1370, y), fill='#dddddd'); g.text((70, y), str(v), fill='black', font=F(16), anchor='rm')
    step = 1290 / len(rows)
    for i, r in enumerate(rows):
        x, y = 80 + i * step, 620 - r['avg_cnt'] / ymax * 520
        g.rectangle((x + step * .15, y, x + step * .85, 620), fill='#d9661f' if r[key] == top[key] else '#3b6ea8')
        g.text((x + step / 2, y - 12), f"{r['avg_cnt']:.0f}", fill='black', font=F(15), anchor='mm')
        g.text((x + step / 2, 640), str(r[key]), fill='black', font=F(17), anchor='mm')
    g.text((725, 675), key, fill='black', font=F(19), anchor='mm')
    im.save(D / 'figures' / f'avg_by_{key}.png')
