#!/usr/bin/env bash
# 瞬变告警 + 站点跟进交接 —— 可复跑小样（curl + 本地站点模拟入口）。
#
# 故事线（坐标单位：度；关键位置按角秒布置，全部在 30"/120s 匹配窗内）：
#   1. 三台设备、五张已实拍快门（质检合格，各 120s）。
#   2. 站点 site-zero 登记跨赤经零点的固定区间 [359.99, 0.02]（端点包含）。
#   3. 测项 TI-1(-18")/TI-2(+6") 跨零点成告警 A；TI-3(+42")/TI-4(+66")
#      相距 24" 成告警 B；A、B 最近的 TI-2/TI-3 相距 36"， initially 分开。
#   4. 站点在线同步拿到 A、B；随后断线，在本地对 A 上的 TI-1 登记跟进
#      FU-DEMO-1（持久化，重启进程仍在）。
#   5. 中心收到桥接测项 TI-5(+24")：距 TI-2、TI-3 各 18"，传递闭包把
#      A、B 合并为告警 M（change #3，lineage=merge）。
#   6. 夜间质检经“现有结果补报入口”把桥接快门判不合格（有效时长 0）：
#      TI-5 退出认定，M 拆回 C（TI-1/TI-2）与 D（TI-3/TI-4）（change #4，
#      lineage=split）。
#   7. 站点恢复联络，一次 sync 按序补齐 #3/#4 两个完整变更：本地跟进沿
#      A -> M(合并) -> C(拆分) 自动接续到 C；补报中心后中心回放历史给出
#      同一处置（继续跟 C）。
#   8. 再把 TI-1 快门质检补报为不合格：C 失去 TI-1 后只剩单设备，C 无
#      后继明确结束（change #5）；跟进 FU-DEMO-1 立即标为应停止，且事后
#      质检恢复、新告警 C2 出现也不会复活它——须用新告警另行登记
#      FU-DEMO-2。
#   9. 重启中心进程（同一数据库/端口），站点再次 sync 不重复、状态不丢。
#
# 每次运行都在全新临时目录中进行，可重复执行：
#   ./examples/transient_demo.sh
#   PORT=8019 ./examples/transient_demo.sh
set -euo pipefail

cd "$(dirname "$0")/.."
PORT="${PORT:-}"
if [ -z "$PORT" ]; then
  PORT=$(python3 -c "import socket;s=socket.socket();s.bind(('127.0.0.1',0));print(s.getsockname()[1]);s.close()")
fi
BASE="http://127.0.0.1:$PORT"
WORK="$(mktemp -d /tmp/obs-transient-demo-XXXXXX)"
SITE_DIR="$WORK/site-zero"
SRV_PID=""

cleanup() {
  [ -n "$SRV_PID" ] && kill "$SRV_PID" 2>/dev/null || true
  echo
  echo "演示工作目录保留在: $WORK（站点持久状态在 $SITE_DIR，可自行删除）"
}
trap cleanup EXIT

# jget <file> <python-expr-using-d>; a leading print(...) is run as a statement.
jget() {
  local file="$1" expr="$2"
  if [[ "$expr" == print\(* ]]; then
    python3 -c "import sys,json;d=json.load(open(sys.argv[1]));$expr" "$file"
  else
    python3 -c "import sys,json;d=json.load(open(sys.argv[1]));print($expr)" "$file"
  fi
}

wait_health() {
  for _ in $(seq 1 60); do
    curl -sf "$BASE/health" > /dev/null 2>&1 && return 0
    sleep 0.25
  done
  echo "中心服务未就绪，日志："; tail -50 "$WORK/server.log" || true
  exit 1
}

echo "== 启动中心后端 (db=$WORK/center.db) =="
python3 server.py --host 127.0.0.1 --port "$PORT" \
  --db "$WORK/center.db" --archive-root "$WORK/archive-sites" > "$WORK/server.log" 2>&1 &
SRV_PID=$!
wait_health
curl -s "$BASE/health" | python3 -m json.tool | sed 's/^/   /'

T0=$(date -u -d '2026-12-05T20:00:00Z' +%s)
ARC=$(python3 -c "print(1/3600)")
RA1=$(python3 -c "print(360-18*$ARC)")   # 359.9950  (-18")
RA2=$(python3 -c "print(6*$ARC)")        # 0.0016667 ( +6")
RA3=$(python3 -c "print(42*$ARC)")       # 0.0116667 ( +42")
RA4=$(python3 -c "print(66*$ARC)")       # 0.0183333 ( +66")
RA5=$(python3 -c "print(24*$ARC)")        # 0.0066667 ( +24")
echo "   关键赤经(度): TI1=$RA1 TI2=$RA2 TI3=$RA3 TI4=$RA4 TI5=$RA5"

echo
echo "== 1. 登记三台设备，并通过【现有结果补报入口】造五张合格实拍快门 =="
for dev in dev-a dev-b dev-c; do
  BODY="{\"device_id\":\"$dev\",\"filters\":[\"R\"]}"
  curl -s -X POST "$BASE/api/devices" -H 'Content-Type: application/json' -d "$BODY" > /dev/null
done
make_shot() { # dev offset_seconds quality -> echoes shot id
  local dev="$1" off="$2" q="${3:-good}"
  BODY="{\"device_id\":\"$dev\",\"actual_start\":$((T0+off)),\"duration_sec\":120,\"quality\":\"$q\",\"grid_id\":\"G\",\"filter\":\"R\"}"
  curl -s -X POST "$BASE/api/results" -H 'Content-Type: application/json' -d "$BODY" \
    | python3 -c "import sys,json;print(json.load(sys.stdin)['shot']['shot_id'])"
}
SH1=$(make_shot dev-a 0)
SH2=$(make_shot dev-b 30)
SH3=$(make_shot dev-a 40)
SH4=$(make_shot dev-c 50)
SH5=$(make_shot dev-b 60)
echo "   快门: SH1=$SH1 SH2=$SH2 SH3=$SH3 SH4=$SH4 SH5=$SH5"

echo
echo "== 2. 启动可独立重启的本地站点模拟入口（自有 SQLite 持久状态）=="
python3 examples/site_sim.py init --state-dir "$SITE_DIR" --center "$BASE" \
  --site-id site-zero --name "零点跟进站" --ra-min 359.99 --ra-max 0.02 --json \
  | tee "$WORK/site-init.json" | python3 -c "import sys,json;d=json.load(sys.stdin);print('   init ok=%s cursor=%s seeded=%s interval=%s' % (d['ok'], d['cursor'], d['seeded_alerts'], d['site']['interval_description']))"

submit_item() { # iid rev ra shot [extra-json]
  local iid="$1" rev="$2" ra="$3" shot="$4" extra="${5:-}"
  local body="{\"item_id\":\"$iid\",\"revision\":$rev,\"shot_id\":\"$shot\",\"ra\":$ra,\"dec\":0.0"
  [ -n "$extra" ] && body="$body,$extra"
  body="$body}"
  curl -s -X POST "$BASE/api/transient/items" -H 'Content-Type: application/json' -d "$body"
}

echo
echo "== 3. 提交 A 簇（TI-1/TI-2 跨赤经零点，角距 24\"）与 B 簇（TI-3/TI-4）=="
submit_item TI-1 1 "$RA1" "$SH1" > "$WORK/r-ti1.json"
R_A=$(submit_item TI-2 1 "$RA2" "$SH2" > "$WORK/r-ti2.json"; jget "$WORK/r-ti2.json" "d['change']['created'][0]['alert_id']")
echo "   告警 A = $R_A （change #$(jget "$WORK/r-ti2.json" "d['change']['seq']")，设备 $(jget "$WORK/r-ti2.json" "d['change']['created'][0]['device_ids']")）"
submit_item TI-3 1 "$RA3" "$SH3" > "$WORK/r-ti3.json"
R_B=$(submit_item TI-4 1 "$RA4" "$SH4" > "$WORK/r-ti4.json"; jget "$WORK/r-ti4.json" "d['change']['created'][0]['alert_id']")
echo "   告警 B = $R_B （change #$(jget "$WORK/r-ti4.json" "d['change']['seq']")，设备 $(jget "$WORK/r-ti4.json" "d['change']['created'][0]['device_ids']")）"
# 幂等演示：同一修订同一内容重提，返回原受理号
DUP=$(submit_item TI-1 1 "$RA1" "$SH1" | python3 -c "import sys,json;d=json.load(sys.stdin);print(d['acceptance_id'], d['idempotent'])")
echo "   重复提交 TI-1 rev1 同内容 -> 原受理 $DUP"
# 同号改内容被拒
CODE=$(submit_item TI-1 1 12.34 "$SH1" | python3 -c "import sys,json;print(json.load(sys.stdin)['error']['code'])")
echo "   同修订改坐标 -> 拒绝码 $CODE"

echo
echo "== 4. 站点在线同步，拿到 A、B 两条现行告警 =="
python3 examples/site_sim.py sync --state-dir "$SITE_DIR" --json > "$WORK/sync1.json"
python3 -c "import json;d=json.load(open('$WORK/sync1.json'));print('   sync applied changes', d['change_seqs'])"
python3 examples/site_sim.py alerts --state-dir "$SITE_DIR" --json \
  | python3 -c "import sys,json;d=json.load(sys.stdin);print('   本地告警:', [(a['alert_id'],a['item_ids']) for a in d['alerts']])"

echo
echo "== 5. 模拟断线：持久切换 link=offline；断线期间仍可登记跟进 =="
python3 examples/site_sim.py link --state-dir "$SITE_DIR" offline --json \
  | python3 -c "import sys,json;print('   link =', json.load(sys.stdin)['link']['link'])"
python3 examples/site_sim.py sync --state-dir "$SITE_DIR" --json \
  | python3 -c "import sys,json;d=json.load(sys.stdin);print('   断线 sync: synced=%s offline=%s' % (d['synced'], d['offline']))"
python3 examples/site_sim.py follow --state-dir "$SITE_DIR" \
  --alert "$R_A" --item TI-1 --id FU-DEMO-1 --note "断线期间已开始实际跟进 TI-1" --json \
  > "$WORK/fu-local.json"
python3 -c "import json;d=json.load(open('$WORK/fu-local.json'))['followup'];print('   本地跟进 %s: status=%s origin=%s item=%s offline=%s reported=%s' % (d['followup_id'],d['status'],d['origin']['alert_id'],d['item_id'],d.get('registered_offline'),d['reported_to_center']))"
# 新进程查询，证明状态独立持久
python3 examples/site_sim.py show --state-dir "$SITE_DIR" --id FU-DEMO-1 --json \
  | python3 -c "import sys,json;d=json.load(sys.stdin)['followup'];print('   新进程重读: 跟进编号保留 =', d['followup_id'], '当前挂在', d['current_alert_id'])"

echo
echo "== 6. 中心收到桥接测项 TI-5：A、B 合并为 M（change #3, lineage=merge）=="
submit_item TI-5 1 "$RA5" "$SH5" > "$WORK/r-ti5.json"
R_M=$(jget "$WORK/r-ti5.json" "d['change']['created'][0]['alert_id']")
echo "   合并告警 M = $R_M"
python3 -c "
import json
d=json.load(open('$WORK/r-ti5.json'))['change']
print('   本次变更 lineage:', [(e['from_alert_id'][-6:], e['to_alert_id'][-6:], e['relation'], e['shared_item_ids']) for e in d['lineage']])
"
curl -s "$BASE/api/transient/alerts/$R_A" > "$WORK/a-after-merge.json"
python3 -c "
import json
d=json.load(open('$WORK/a-after-merge.json'))
print('   旧告警 A 按编号查回: status=%s end_reason=%s 内容测项=%s' % (d['status'], d['end_reason'], [i['item_id'] for i in d['items']]))
print('   A 的后继:', [(s['to_alert_id'][-6:], s['relation']) for s in d['successors']])
"

echo
echo "== 7. 夜间质检补报桥接快门不合格（现有 /api/shots/{id}/result 入口）：M 拆成 C/D =="
BODY="{\"quality\":\"fail\",\"actual_start\":$((T0+60)),\"duration_sec\":120}"
curl -s -X POST "$BASE/api/shots/$SH5/result" -H 'Content-Type: application/json' -d "$BODY" \
  > "$WORK/qc-bridge.json"
QC_SEQ=$(jget "$WORK/qc-bridge.json" "d['transient_change']['seq']")
echo "   桥接快门 qualified_sec=$(jget "$WORK/qc-bridge.json" "d['qualified_sec']")，触发 change #$QC_SEQ"
curl -s "$BASE/api/transient/changes/$QC_SEQ" > "$WORK/ch4.json"
R_C=$(jget "$WORK/ch4.json" "next(a['alert_id'] for a in d['change']['created'] if 'TI-1' in a['item_ids'])")
R_D=$(jget "$WORK/ch4.json" "next(a['alert_id'] for a in d['change']['created'] if 'TI-3' in a['item_ids'])")
python3 -c "
import json
d=json.load(open('$WORK/ch4.json'))['change']
for a in d['created']:
    print('   拆分新告警:', a['alert_id'][-6:], a['item_ids'], a['device_ids'])
print('   拆分 lineage:', [(e['from_alert_id'][-6:], e['to_alert_id'][-6:], e['relation']) for e in d['lineage']])
print('   本站跟进所在分支 C =', '$R_C'[-6:], '；另一分支 D =', '$R_D'[-6:])
"

echo
echo "== 8. 恢复联络：站点一次 sync 补齐 #3/#4 完整变更，跟进自动接续并补报 =="
python3 examples/site_sim.py link --state-dir "$SITE_DIR" online --json > /dev/null
python3 examples/site_sim.py sync --state-dir "$SITE_DIR" --json > "$WORK/sync2.json"
jget "$WORK/sync2.json" "print('   sync 应用变更 seq =', d['change_seqs'], '；补报跟进 =', d['followups_uploaded'])"
python3 -c "
import json
d=json.load(open('$WORK/sync2.json'))
fu=[f for f in d['followups'] if f['followup_id']=='FU-DEMO-1'][0]
print('   站点侧 FU-DEMO-1: status=%s current=%s' % (fu['status'], fu['current_alert_id']))
print('   本地接续轨迹:', [(h['seq'],h['kind'],(h.get('to_alert_id') or '').split('_')[-1][:6] if h.get('to_alert_id') else None) for h in fu['history']])
"
curl -s "$BASE/api/transient/followups/FU-DEMO-1" > "$WORK/fu-center.json"
python3 -c "
import json
d=json.load(open('$WORK/fu-center.json'))
print('   中心侧处置: status=%s current=%s' % (d['status'], d['current_alert_id']))
print('   中心回放轨迹:', [(h['seq'],h['kind'],(h.get('to_alert_id') or '').split('_')[-1][:6] if h.get('to_alert_id') else None) for h in d['history']])
assert d['status']=='following' and d['current_alert_id']=='$R_C', 'merge/split 接续结果应为 C'
print('   >>> 断线期间的跟进在合并+拆分后明确接续到拆分分支 C（TI-1/TI-2）')
"

echo
echo "== 9. TI-1 快门质检补报不合格：C 无后继结束，原跟进应停止且不可复活 =="
BODY="{\"quality\":\"fail\",\"actual_start\":$T0,\"duration_sec\":120}"
curl -s -X POST "$BASE/api/shots/$SH1/result" -H 'Content-Type: application/json' -d "$BODY" \
  > "$WORK/qc-ti1-fail.json"
STOP_SEQ=$(jget "$WORK/qc-ti1-fail.json" "d['transient_change']['seq']")
echo "   触发 change #$STOP_SEQ（C 失去 TI-1 后仅剩单设备，不再成告警）"
python3 examples/site_sim.py sync --state-dir "$SITE_DIR" --json > "$WORK/sync3.json"
python3 examples/site_sim.py show --state-dir "$SITE_DIR" --id FU-DEMO-1 --json \
  | python3 -c "import sys,json;d=json.load(sys.stdin)['followup'];print('   站点侧 FU-DEMO-1: status=%s stop=%s' % (d['status'], d['stop']))"
curl -s "$BASE/api/transient/followups/FU-DEMO-1" | python3 -c "import sys,json;d=json.load(sys.stdin);print('   中心侧 FU-DEMO-1: status=%s stop=%s' % (d['status'], d['stop']))"
# 迟到的重复补报不能复活
curl -s -X POST "$BASE/api/transient/followups" -H 'Content-Type: application/json' \
  -d "{\"followup_id\":\"FU-DEMO-1\",\"site_id\":\"site-zero\",\"alert_id\":\"$R_A\",\"item_id\":\"TI-1\"}" \
  | python3 -c "import sys,json;d=json.load(sys.stdin);print('   迟到重复补报后状态仍为:', d['followup']['status'], '(idempotent=%s)' % d['idempotent'])"

echo
echo "== 10. 质检恢复 -> 新告警 C2；旧跟进不复活，须用新告警另行登记 =="
BODY="{\"quality\":\"good\",\"actual_start\":$T0,\"duration_sec\":120}"
curl -s -X POST "$BASE/api/shots/$SH1/result" -H 'Content-Type: application/json' -d "$BODY" \
  > "$WORK/qc-ti1-ok.json"
C2_SEQ=$(jget "$WORK/qc-ti1-ok.json" "d['transient_change']['seq']")
python3 examples/site_sim.py sync --state-dir "$SITE_DIR" --json > "$WORK/sync4.json"
R_C2=$(curl -s "$BASE/api/transient/alerts?status=active&site_id=site-zero" \
  | python3 -c "import sys,json;print(next(a['alert_id'] for a in json.load(sys.stdin)['alerts'] if 'TI-1' in a['item_ids']))")
echo "   质检恢复触发 change #$C2_SEQ，TI-1/TI-2 以新编号 $R_C2 重新告警（旧 C 不复活）"
python3 examples/site_sim.py follow --state-dir "$SITE_DIR" --alert "$R_C2" --item TI-1 \
  --id FU-DEMO-2 --note "重新合格后按新告警另行登记" --json > "$WORK/fu2-local.json"
python3 examples/site_sim.py sync --state-dir "$SITE_DIR" --json > "$WORK/sync5.json"
python3 -c "import json;d=json.load(open('$WORK/sync5.json'));print('   新跟进 FU-DEMO-2 补报:', d['followups_uploaded'])"
curl -s "$BASE/api/transient/followups/FU-DEMO-2" | python3 -c "import sys,json;d=json.load(sys.stdin);print('   新跟进中心处置: status=%s current=%s' % (d['status'], d['current_alert_id']))"
curl -s "$BASE/api/transient/followups/FU-DEMO-1" | python3 -c "import sys,json;d=json.load(sys.stdin);assert d['status']=='should_stop';print('   原 FU-DEMO-1 保持 should_stop，未被重新激活')"

echo
echo "== 11. 重启中心进程（同一数据库/端口），站点恢复同步不重复、状态不丢 =="
kill "$SRV_PID" 2>/dev/null || true
wait "$SRV_PID" 2>/dev/null || true
python3 server.py --host 127.0.0.1 --port "$PORT" \
  --db "$WORK/center.db" --archive-root "$WORK/archive-sites" > "$WORK/server-restart.log" 2>&1 &
SRV_PID=$!
wait_health
python3 examples/site_sim.py sync --state-dir "$SITE_DIR" --json \
  | python3 -c "import sys,json;d=json.load(sys.stdin);print('   重启后 sync: applied=%s cursor=%s' % (d['changes_applied'], d['cursor']))"
curl -s "$BASE/api/transient/overview" | python3 -c "import sys,json;d=json.load(sys.stdin);print('   中心概览:', {k:d[k] for k in ('change_count','alert_total','alert_active','site_count','followup_total','followup_following','followup_should_stop')})"

echo
echo "== 小样完成 =="
echo "   复跑: PORT=$PORT ./examples/transient_demo.sh （端口每次自动选取）"
echo "   站点状态目录: $SITE_DIR （可用 examples/site_sim.py status/show/followups 继续查询）"
