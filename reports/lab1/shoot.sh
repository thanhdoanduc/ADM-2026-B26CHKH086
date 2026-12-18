#!/bin/zsh
# Chụp ảnh thật từng bước Lab 1 bằng Terminal + screencapture
ROOT=/Users/doanthanh/Documents/backup_google/Shome/ADM_Labs
OUT=$ROOT/reports/lab1/shots
mkdir -p $OUT
SETUP="cd $ROOT; export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home; export PATH=\$JAVA_HOME/bin:\$PATH; export PS1='B26CHKH086 ADM_Labs % '; clear"

shoot() {  # $1=ten file  $2=tieu de  $3=lenh  $4=font  $5=chieu cao  $6=lenh hien thi
  rm -f /tmp/shot_done
  printf "%s\n" "${6:-$3}" | sed "s/^/B26CHKH086 ADM_Labs % /" > /tmp/shot_disp.txt
  CMD="$SETUP; cat /tmp/shot_disp.txt; $3; touch /tmp/shot_done"
  WID=$(osascript <<EOF
tell application "Terminal"
  activate
  set t to do script "$(echo $CMD | sed 's/\\/\\\\/g; s/"/\\"/g')"
  set w to first window whose tabs contains t
  set custom title of t to "$2"
  set font size of t to ${4:-12}
  set bounds of w to {20, 40, 1700, ${5:-700}}
  return id of w
end tell
EOF
)
  for i in {1..120}; do [ -f /tmp/shot_done ] && break; sleep 1; done
  sleep 2
  osascript -e 'tell application "Terminal" to activate'
  screencapture -x -o -l $WID $OUT/$1.png
  osascript -e "tell application \"Terminal\" to close (every window whose id is $WID) saving no" >/dev/null 2>&1
  echo "saved $1"
}

T="Đoàn Đức Thành - B26CHKH086"
shoot s1_versions "$T — kiểm tra phiên bản" ".venv/bin/python --version; java -version; echo \$JAVA_HOME; which java; .venv/bin/python -c 'import pyspark; print(pyspark.__version__)'" 13 520
shoot s2_input "$T — dữ liệu đầu vào" "ls -l data/raw/hour.csv; head -n 6 data/raw/hour.csv; wc -l data/raw/hour.csv" 12 420
shoot s3_smoke5 "$T — smoke test 5 nhóm" ".venv/bin/python scripts/lab1_smoke.py 2>/dev/null" 11 900
shoot s4_change10 "$T — thay đổi 10 nhóm" "cp scripts/lab1_smoke.py /tmp/lab1_smoke.orig; sed -i '' \"s/% 5)/% 10)/; s/== 5\$/== 10/; s/c == 2000/c == 1000/\" scripts/lab1_smoke.py; diff /tmp/lab1_smoke.orig scripts/lab1_smoke.py; .venv/bin/python scripts/lab1_smoke.py 2>/dev/null | tr -d ' \n'; echo; cp /tmp/lab1_smoke.orig scripts/lab1_smoke.py; echo '--- da khoi phuc ma mac dinh ---'; diff /tmp/lab1_smoke.orig scripts/lab1_smoke.py && echo OK" 12 600 "sed -i s/%5/%10/ (doi 5 nhom thanh 10 nhom) scripts/lab1_smoke.py\ndiff lab1_smoke.py.orig scripts/lab1_smoke.py\n.venv/bin/python scripts/lab1_smoke.py\n(khoi phuc ma mac dinh)"
shoot s5_explore "$T — lab1_explore.py" ".venv/bin/python scripts/lab1_explore.py 2>/dev/null" 9 1100
