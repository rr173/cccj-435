#!/usr/bin/env bash
# 可复现校准数据产品 —— 可复跑小样（curl + 可独立重启的本地处理入口）。
#
# 故事线：
#   1. 注册存储站、设备；造两张已完成并归档（两副本、SHA-256 校验）的原始快门
#      RAW-1/RAW-2，以及两张校准快门 CAL-1/CAL-2。
#   2. 管理员登记校准帧 CF-1/CAL-2（类型/滤镜/设备/适用实际开始时间区间），
#      重复登记幂等；登记版本化配方 RP（新参数=新修订，相同参数幂等）。
#   3. 研究员用同一配方为两张原始快门提交产品请求 REQ-1（每个原始快门显式
#      指定校准帧编号+修订号）；中心受理即冻结；重复提交幂等，改输入被拒。
#   4. 独立进程的本地 worker 认领、逐帧校验取回、确定性处理、回传并由中心
#      哈希校验后原子提交；下载产品并核对摘要；再跑一次不产生重复产品/文件。
#   5. 校准帧 CF-1 出新修订；研究员用同一请求配方的新修订另建 REQ-2，生成
#      新版本产品，并通过 diff 接口说明它与旧产品的差异。
#   6. 撤销售准帧：已成功产品与来源不变、仍可下载；新请求被阻止。
#   7. 归档副本损坏：worker 校验失败、请求进入可重试的 failed 且没有半个
#      产品；用 heal 恢复完好副本后 retry 成功。
#   8. 重启中心：状态、冻结来源与产品字节全部保留；重启后重复请求仍幂等。
#
# 每次运行都在全新临时目录中进行，可重复执行：
#   ./examples/calibration_demo.sh
#   PORT=8021 ./examples/calibration_demo.sh
set -euo pipefail

cd "$(dirname "$0")/.."
PORT="${PORT:-}"
if [ -z "$PORT" ]; then
  PORT=$(python3 -c "import socket;s=socket.socket();s.bind(('127.0.0.1',0));print(s.getsockname()[1]);s.close()")
fi
BASE="http://127.0.0.1:$PORT"
WORK="$(mktemp -d /tmp/obs-calibration-demo-XXXXXX)"
WORKER_DIR="$WORK/worker"
SRV_PID=""

cleanup() {
  [ -n "$SRV_PID" ] && kill "$SRV_PID" 2>/dev/null || true
  echo
  echo "演示工作目录保留在: $WORK（worker 持久状态在 $WORKER_DIR，可自行删除）"
}
trap cleanup EXIT

jget() {
  local file="$1" expr="$2"
  if [ "$file" = "/dev/stdin" ]; then
    python3 -c "import sys,json;d=json.load(sys.stdin);print($expr)"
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

# 造一张已完成、已归档的快门，输出 "<shot_id> <sha256> <file>"。
make_shot() {
  local seed="$1" filter="$2" when="$3" name="$4"
  local shot data sha
  shot=$(curl -s -X POST "$BASE/api/results" -H 'Content-Type: application/json' \
    -d "{\"device_id\":\"dev-1\",\"actual_start\":\"$when\",\"duration_sec\":60,\"quality\":\"good\",\"filter\":\"$filter\"}" \
    | jget /dev/stdin "d['shot']['shot_id']")
  python3 -c "
import hashlib,sys
out=bytearray();c=0
while len(out)<8192:
    out.extend(hashlib.sha256(f'$seed:{c}'.encode()).digest());c+=1
open('$WORK/$name.raw','wb').write(bytes(out[:8192]))"
  data="$WORK/$name.raw"
  sha=$(sha256sum "$data" | cut -d' ' -f1)
  curl -s -X POST "$BASE/api/archives?shot_id=$shot&sha256=$sha&sites=school-a,school-b,school-c" \
    -H 'Content-Type: application/octet-stream' --data-binary "@$data" > /dev/null
  echo "$shot $sha $data"
}

echo "== 启动中心后端 (db=$WORK/center.db, archive=$WORK/sites) =="
python3 server.py --host 127.0.0.1 --port "$PORT" \
  --db "$WORK/center.db" --archive-root "$WORK/sites" > "$WORK/server.log" 2>&1 &
SRV_PID=$!
wait_health
curl -s "$BASE/health" | python3 -m json.tool | sed 's/^/   /'

echo "== 1. 存储站 + 设备 + 四张已归档快门 =="
for s in school-a school-b school-c; do
  curl -s -X POST "$BASE/api/archive-sites" -H 'Content-Type: application/json' \
    -d "{\"site_id\":\"$s\",\"quota_bytes\":52428800}" > /dev/null
done
curl -s -X POST "$BASE/api/devices" -H 'Content-Type: application/json' \
  -d '{"device_id":"dev-1","filters":["R","V"]}' > /dev/null
read -r RAW1 SHA_RAW1 F_RAW1 <<< "$(make_shot 1 R 2026-12-05T20:00:00Z raw1)"
read -r RAW2 SHA_RAW2 F_RAW2 <<< "$(make_shot 2 R 2026-12-05T20:05:00Z raw2)"
read -r CAL1 SHA_CAL1 F_CAL1 <<< "$(make_shot 11 R 2026-12-05T19:00:00Z cal1)"
read -r CAL2 SHA_CAL2 F_CAL2 <<< "$(make_shot 12 R 2026-12-05T19:05:00Z cal2)"
echo "   原始快门: $RAW1 $RAW2 ; 校准快门: $CAL1 $CAL2"

echo "== 2. 登记校准帧（幂等）与版本化配方 =="
WIN='"valid_start":"2026-12-05T18:00:00Z","valid_end":"2026-12-05T22:00:00Z"'
curl -s -X POST "$BASE/api/calibration/frames" -H 'Content-Type: application/json' \
  -d "{\"cal_frame_id\":\"CF-1\",\"shot_id\":\"$CAL1\",\"cal_type\":\"flat\",\"filter\":\"R\",\"device_id\":\"dev-1\",$WIN}" \
  | jget /dev/stdin "'CF-1 rev='+str(d['calibration_frame']['current_revision'])+' created='+str(d['created'])"
# 重复登记 -> 幂等，不产生新修订
curl -s -X POST "$BASE/api/calibration/frames" -H 'Content-Type: application/json' \
  -d "{\"cal_frame_id\":\"CF-1\",\"shot_id\":\"$CAL1\",\"cal_type\":\"flat\",\"filter\":\"R\",\"device_id\":\"dev-1\",$WIN}" \
  | jget /dev/stdin "'   重复登记 CF-1 idempotent='+str(d['idempotent'])+' rev='+str(d['calibration_frame']['current_revision'])"
curl -s -X POST "$BASE/api/calibration/frames" -H 'Content-Type: application/json' \
  -d "{\"cal_frame_id\":\"CF-2\",\"shot_id\":\"$CAL2\",\"cal_type\":\"dark\",\"filter\":\"R\",\"device_id\":\"dev-1\",$WIN}" > /dev/null
# 配方 rev1 / rev2；相同参数回到 rev1
curl -s -X POST "$BASE/api/calibration/recipes" -H 'Content-Type: application/json' \
  -d '{"recipe_id":"RP","kind":"calibration_pipeline","params":{"combine":"subtract","scale":2,"offset":1}}' > "$WORK/rp1.json"
RP_REV1=$(jget "$WORK/rp1.json" "d['recipe']['revision']")
curl -s -X POST "$BASE/api/calibration/recipes" -H 'Content-Type: application/json' \
  -d '{"recipe_id":"RP","kind":"calibration_pipeline","params":{"combine":"subtract","scale":3,"offset":1}}' > "$WORK/rp2.json"
RP_REV2=$(jget "$WORK/rp2.json" "d['recipe']['revision']")
echo "   配方 RP 修订: rev1=$RP_REV1 rev2=$RP_REV2"
curl -s -X POST "$BASE/api/calibration/recipes" -H 'Content-Type: application/json' \
  -d '{"recipe_id":"RP","kind":"calibration_pipeline","params":{"combine":"subtract","scale":2,"offset":1}}' \
  | jget /dev/stdin "'   相同参数幂等回到 rev='+str(d['recipe']['revision'])"

echo "== 3. 提交产品请求 REQ-1（冻结校准帧/配方修订）=="
curl -s -X POST "$BASE/api/calibration/requests" -H 'Content-Type: application/json' -d "{
  \"request_id\":\"REQ-1\",\"recipe_id\":\"RP\",\"recipe_revision\":$RP_REV1,
  \"inputs\":[
    {\"shot_id\":\"$RAW1\",\"cal_frame_id\":\"CF-1\",\"cal_revision\":1},
    {\"shot_id\":\"$RAW2\",\"cal_frame_id\":\"CF-2\",\"cal_revision\":1}
  ]}" > "$WORK/req1.json"
jget "$WORK/req1.json" "'   受理 created='+str(d['created'])+' status='+d['request']['status']"
# 重复提交 -> 幂等
curl -s -X POST "$BASE/api/calibration/requests" -H 'Content-Type: application/json' -d "{
  \"request_id\":\"REQ-1\",\"recipe_id\":\"RP\",\"recipe_revision\":$RP_REV1,
  \"inputs\":[
    {\"shot_id\":\"$RAW1\",\"cal_frame_id\":\"CF-1\",\"cal_revision\":1},
    {\"shot_id\":\"$RAW2\",\"cal_frame_id\":\"CF-2\",\"cal_revision\":1}
  ]}" | jget /dev/stdin "'   重复提交 idempotent='+str(d['idempotent'])"
# 改输入 -> 409 拒绝
curl -s -o "$WORK/conflict.json" -w '%{http_code}\n' -X POST "$BASE/api/calibration/requests" \
  -H 'Content-Type: application/json' -d "{
  \"request_id\":\"REQ-1\",\"recipe_id\":\"RP\",\"recipe_revision\":$RP_REV1,
  \"inputs\":[
    {\"shot_id\":\"$RAW1\",\"cal_frame_id\":\"CF-2\",\"cal_revision\":1},
    {\"shot_id\":\"$RAW2\",\"cal_frame_id\":\"CF-2\",\"cal_revision\":1}
  ]}" | sed 's/^/   改动输入 HTTP /'
jget "$WORK/conflict.json" "'   拒绝码: '+d['error']['code']"

echo "== 4. 本地 worker 处理（可独立重启的进程）=="
python3 examples/product_worker.py init --state-dir "$WORKER_DIR" --center "$BASE" --worker-id demo-worker --json > /dev/null
python3 examples/product_worker.py work --state-dir "$WORKER_DIR" --json > "$WORK/work1.json"
jget "$WORK/work1.json" "'   处理 '+str(d['processed'])+' 个, 状态='+d['results'][0]['state']+' sha='+d['results'][0]['sha256'][:16]"
SHA_V1=$(jget "$WORK/work1.json" "d['results'][0]['sha256']")
PRD1=$(curl -s "$BASE/api/calibration/requests/REQ-1" | jget /dev/stdin "d['request']['latest_product']['product_id']")
# 下载并核对摘要
curl -s "$BASE/api/calibration/products/$PRD1/content" -o "$WORK/v1.product"
echo "   下载产品摘要: $(sha256sum "$WORK/v1.product" | cut -d' ' -f1)"
[ "$(sha256sum "$WORK/v1.product" | cut -d' ' -f1)" = "$SHA_V1" ] && echo "   产品 SHA-256 一致"
# 再跑 worker：队列空，不产生重复
python3 examples/product_worker.py work --state-dir "$WORKER_DIR" --json \
  | jget /dev/stdin "'   再次 worker 处理数='+str(d['processed'])+'（无重复产品）'"
find "$WORK/sites/products" -maxdepth 1 -type f | wc -l | xargs echo "   产品目录内容寻址文件数:"

echo "== 5. 校准帧 CF-1 出新修订 + 配方新修订，另建新版本产品并 diff =="
# CF-1 修订 2 指向另一张校准快门（仍覆盖原始快门实际开始时间）
curl -s -X POST "$BASE/api/calibration/frames" -H 'Content-Type: application/json' \
  -d "{\"cal_frame_id\":\"CF-1\",\"shot_id\":\"$CAL2\",\"cal_type\":\"flat\",\"filter\":\"R\",\"device_id\":\"dev-1\",$WIN}" \
  | jget /dev/stdin "'   CF-1 当前修订 -> rev'+str(d['calibration_frame']['current_revision'])"
curl -s -X POST "$BASE/api/calibration/requests" -H 'Content-Type: application/json' -d "{
  \"request_id\":\"REQ-2\",\"recipe_id\":\"RP\",\"recipe_revision\":$RP_REV2,
  \"inputs\":[
    {\"shot_id\":\"$RAW1\",\"cal_frame_id\":\"CF-1\",\"cal_revision\":2},
    {\"shot_id\":\"$RAW2\",\"cal_frame_id\":\"CF-2\",\"cal_revision\":1}
  ]}" > /dev/null
python3 examples/product_worker.py work --state-dir "$WORKER_DIR" --json > "$WORK/work2.json"
SHA_V2=$(jget "$WORK/work2.json" "d['results'][0]['sha256']")
PRD2=$(curl -s "$BASE/api/calibration/requests/REQ-2" | jget /dev/stdin "d['request']['latest_product']['product_id']")
echo "   新版本 sha=${SHA_V2:0:16}（旧 ${SHA_V1:0:16}）"
[ "$SHA_V1" != "$SHA_V2" ] && echo "   修订后产品内容确实不同"
curl -s "$BASE/api/calibration/diff?a=$PRD1&b=$PRD2" > "$WORK/diff.json"
jget "$WORK/diff.json" "'   diff: recipe_changed='+str(d['diff']['recipe_changed'])+' content_changed='+str(d['diff']['content_changed'])+' raw_shutters_changed='+str(d['diff']['raw_shutters_changed'])"
jget "$WORK/diff.json" "'   校准帧变化: '+str(d['diff']['calibration_changed'])"
# 旧产品仍可查、可下载
curl -s "$BASE/api/calibration/products/$PRD1/content" -o "$WORK/v1-again.product"
cmp "$WORK/v1.product" "$WORK/v1-again.product" && echo "   旧产品来源与字节未被改写"

echo "== 6. 撤销 CF-2：已受理请求不变，新请求被阻止 =="
curl -s -X POST "$BASE/api/calibration/frames/CF-2/revoke" -H 'Content-Type: application/json' \
  -d '{"reason":"退役"}' | jget /dev/stdin "'   撤销 created='+str(d['created'])"
curl -s "$BASE/api/calibration/requests/REQ-1" \
  | jget /dev/stdin "'   REQ-1 仍为 status='+d['request']['status']+' 冻结校准帧='+d['request']['frozen']['inputs'][1]['cal_frame_id']+'#'+str(d['request']['frozen']['inputs'][1]['cal_revision'])"
curl -s "$BASE/api/calibration/products/$PRD1/content" -o /dev/null && echo "   已成功产品撤销后仍可下载"
curl -s -o "$WORK/after-revoke.json" -w '%{http_code}\n' -X POST "$BASE/api/calibration/requests" \
  -H 'Content-Type: application/json' -d "{
  \"request_id\":\"REQ-3\",\"recipe_id\":\"RP\",\"recipe_revision\":$RP_REV1,
  \"inputs\":[
    {\"shot_id\":\"$RAW1\",\"cal_frame_id\":\"CF-1\",\"cal_revision\":2},
    {\"shot_id\":\"$RAW2\",\"cal_frame_id\":\"CF-2\",\"cal_revision\":1}
  ]}" | sed 's/^/   用已撤销校准帧建新请求 HTTP /'
jget "$WORK/after-revoke.json" "'   拒绝码: '+d['error']['code']"

echo "== 7. 归档副本损坏 -> 校验失败可重试，heal 后成功 =="
# 造一张专用校准帧 CF-3；请求先在帧完好时受理（通过校验），再损坏其磁盘副本。
read -r CAL3 SHA_CAL3 F_CAL3 <<< "$(make_shot 13 R 2026-12-05T19:30:00Z cal3)"
read -r RAW3 SHA_RAW3 F_RAW3 <<< "$(make_shot 3 R 2026-12-05T21:00:00Z raw3)"
curl -s -X POST "$BASE/api/calibration/frames" -H 'Content-Type: application/json' \
  -d "{\"cal_frame_id\":\"CF-3\",\"shot_id\":\"$CAL3\",\"cal_type\":\"bias\",\"filter\":\"R\",\"device_id\":\"dev-1\",$WIN}" > /dev/null
ARCH3=$(curl -s "$BASE/api/shots/$CAL3/archive" | jget /dev/stdin "d['archive']['archive_id']")
cp "$F_CAL3" "$WORK/cal3.good"
# 先提交并成功受理（此时所有副本完好、校验通过）。
curl -s -X POST "$BASE/api/calibration/requests" -H 'Content-Type: application/json' -d "{
  \"request_id\":\"REQ-FAIL\",\"recipe_id\":\"RP\",\"recipe_revision\":$RP_REV1,
  \"inputs\":[{\"shot_id\":\"$RAW3\",\"cal_frame_id\":\"CF-3\",\"cal_revision\":1}]}" > /dev/null
# 受理后再损坏承载该摘要的所有站点对象（worker 取帧时逐副本校验失败）。
mapfile -t OBJ_PATHS < <(find "$WORK/sites/sites" -path "*/objects/$SHA_CAL3" -type f)
echo "   找到 ${#OBJ_PATHS[@]} 个在校验副本，受理后全部损坏"
HEAL_SITE=""
for obj in "${OBJ_PATHS[@]}"; do
  sid=$(basename "$(dirname "$(dirname "$obj")")")
  [ -z "$HEAL_SITE" ] && HEAL_SITE="$sid"
  head -c 128 /dev/zero > "$obj"   # 截断/覆写 -> SHA-256 不再匹配
done
echo "   将在站点 $HEAL_SITE 上做 heal 恢复"
python3 examples/product_worker.py work --state-dir "$WORKER_DIR" --json > "$WORK/workfail.json" || true
jget "$WORK/workfail.json" "'   损坏后 worker 结果: '+d['results'][0]['state']+' / '+d['results'][0]['error_code']"
curl -s "$BASE/api/calibration/requests/REQ-FAIL" \
  | jget /dev/stdin "'   中心请求状态='+d['request']['status']+' 产品数='+str(len(d['request']['products']))"
# 恢复：用完好字节在一个站点 heal（重新落盘并复核摘要、恢复逻辑副本）。
B64=$(base64 -w0 "$WORK/cal3.good")
curl -s -X POST "$BASE/api/archives/$ARCH3/heal/$HEAL_SITE" -H 'Content-Type: application/json' \
  -d "{\"content_base64\":\"$B64\"}" > /dev/null
curl -s "$BASE/api/shots/$CAL3/archive/content" -o "$WORK/cal3.fetched"
cmp "$WORK/cal3.good" "$WORK/cal3.fetched" && echo "   归档 heal 后校验取回一致"
curl -s -X POST "$BASE/api/calibration/requests/REQ-FAIL/retry" -H 'Content-Type: application/json' -d '{}' \
  | jget /dev/stdin "'   retry 后状态='+d['request']['status']"
python3 examples/product_worker.py work --state-dir "$WORKER_DIR" --json \
  | jget /dev/stdin "'   重试处理: '+d['results'][0]['state']"

echo "== 8. 重启中心：状态/来源/产品保留，重复请求仍幂等 =="
kill "$SRV_PID"; SRV_PID=""; sleep 1
python3 server.py --host 127.0.0.1 --port "$PORT" \
  --db "$WORK/center.db" --archive-root "$WORK/sites" > "$WORK/server2.log" 2>&1 &
SRV_PID=$!
wait_health
curl -s "$BASE/api/calibration/requests/REQ-1" \
  | jget /dev/stdin "'   重启后 REQ-1 status='+d['request']['status']+' 产品版本数='+str(len(d['request']['products']))"
curl -s "$BASE/api/calibration/products/$PRD1/content" -o "$WORK/v1-post-restart.product"
cmp "$WORK/v1.product" "$WORK/v1-post-restart.product" && echo "   重启后产品字节一致"
curl -s -X POST "$BASE/api/calibration/requests" -H 'Content-Type: application/json' -d "{
  \"request_id\":\"REQ-1\",\"recipe_id\":\"RP\",\"recipe_revision\":$RP_REV1,
  \"inputs\":[
    {\"shot_id\":\"$RAW1\",\"cal_frame_id\":\"CF-1\",\"cal_revision\":1},
    {\"shot_id\":\"$RAW2\",\"cal_frame_id\":\"CF-2\",\"cal_revision\":1}
  ]}" | jget /dev/stdin "'   重启后重复请求 idempotent='+str(d['idempotent'])"
# 重启 worker 进程（同一持久状态目录）也能继续工作
python3 examples/product_worker.py status --state-dir "$WORKER_DIR" --json \
  | jget /dev/stdin "'   worker 重启后仍在, runs='+str(d['status']['runs'])"

echo
echo "== 全部演示完成 =="
echo "   产品目录: $WORK/sites/products （内容寻址，按 SHA-256 去重）"
echo "   中心概览:"
curl -s "$BASE/api/calibration/overview" | python3 -m json.tool | sed 's/^/     /'

echo "== 关键断言（任一不满足即以非零码退出）=="
fail=0
assert() { if [ "$1" = "$2" ]; then echo "   ok   $3"; else echo "   FAIL $3 (got '$1' want '$2')"; fail=1; fi; }
OV=$(curl -s "$BASE/api/calibration/overview")
assert "$(echo "$OV" | jget /dev/stdin "d['request_count']")" "3" "三个产品请求全部有结果"
assert "$(echo "$OV" | jget /dev/stdin "d['product_count']")" "3" "三个成功产品版本"
assert "$(curl -s "$BASE/api/calibration/requests/REQ-1" | jget /dev/stdin "d['request']['status']")" "succeeded" "REQ-1 成功且来源冻结"
assert "$(curl -s "$BASE/api/calibration/requests/REQ-FAIL" | jget /dev/stdin "d['request']['status']")" "succeeded" "损坏-恢复-重试后 REQ-FAIL 成功"
assert "$(curl -s "$BASE/api/calibration/requests/REQ-FAIL" | jget /dev/stdin "str(len(d['request']['attempt_history'])>=2)")" "True" "REQ-FAIL 保留失败+成功完整尝试史"
assert "$(find "$WORK/sites/products" -maxdepth 1 -type f -name '*.part' | wc -l)" "0" "无半截临时产品"
assert "$(find "$WORK/sites/products/tmp" -type f 2>/dev/null | wc -l)" "0" "暂存目录已清空"
if [ "$fail" -ne 0 ]; then echo "存在失败断言"; exit 1; fi
echo "   全部断言通过"
