#!/usr/bin/env bash
# 原片归档 / 取回 / 撤站 —— 可复跑小样（curl 版）。
#
# 流程：起服务 -> 注册三个存储站 -> 造一个已完成快门 -> 归档原片（两副本）
#       -> 校验取回 -> 撤掉一个站（分步推进）-> 确认原片仍可从两处剩余站点取回。
#
# 每次运行在全新临时目录中进行，可重复执行：
#   ./examples/archive_demo.sh            # 自动选端口，跑完清理
#   PORT=8010 ./examples/archive_demo.sh  # 指定端口
set -euo pipefail

cd "$(dirname "$0")/.."
PORT="${PORT:-8017}"
WORK="$(mktemp -d /tmp/obs-archive-demo-XXXXXX)"
BASE="http://127.0.0.1:$PORT"
SRV_PID=""

cleanup() {
  [ -n "$SRV_PID" ] && kill "$SRV_PID" 2>/dev/null || true
  echo "演示目录保留在: $WORK（可自行删除）"
}
trap cleanup EXIT

echo "== 启动服务 (db/sites 都在 $WORK) =="
python3 server.py --host 127.0.0.1 --port "$PORT" \
  --db "$WORK/obs.db" --archive-root "$WORK/sites" > "$WORK/server.log" 2>&1 &
SRV_PID=$!
for _ in $(seq 1 40); do
  curl -sf "$BASE/health" > /dev/null 2>&1 && break
  sleep 0.25
done

jq_get() { python3 -c "import sys,json;d=json.load(sys.stdin);print($1)"; }

echo "== 1. 注册三个原片存储站（独立目录 + 字节额度）=="
for s in school-a school-b school-c; do
  curl -s -X POST "$BASE/api/archive-sites" -H 'Content-Type: application/json' \
    -d "{\"site_id\":\"$s\",\"quota_bytes\":10485760}" | jq_get "d['site']['site_id']+'  quota='+str(d['site']['quota_bytes'])"
done

echo "== 2. 造一个已有实拍结果的快门 =="
curl -s -X POST "$BASE/api/devices" -H 'Content-Type: application/json' \
  -d '{"device_id":"scope-1","filters":["R"]}' > /dev/null
SHOT=$(curl -s -X POST "$BASE/api/results" -H 'Content-Type: application/json' \
  -d '{"device_id":"scope-1","duration_sec":30,"quality":"good"}' | jq_get "d['shot']['shot_id']")
echo "   快门: $SHOT"

echo "== 3. 生成一张 256 KiB 原片并归档（允许三站，落两站）=="
python3 -c "import os,hashlib;open('$WORK/frame.raw','wb').write(os.urandom(262144))"
SHA=$(sha256sum "$WORK/frame.raw" | cut -d' ' -f1)
echo "   sha256: $SHA"
curl -s -X POST "$BASE/api/archives?shot_id=$SHOT&sha256=$SHA&sites=school-a,school-b,school-c" \
  -H 'Content-Type: application/octet-stream' --data-binary "@$WORK/frame.raw" \
  | jq_get "d['archive']['status']+'  copies='+str([c['site_id'] for c in d['archive']['copies']])"

echo "== 4. 按快门取回原片并校验 =="
curl -s "$BASE/api/shots/$SHOT/archive/content" -o "$WORK/fetched.raw"
cmp "$WORK/frame.raw" "$WORK/fetched.raw" && echo "   取回内容与归档一致"

echo "== 5. 重复提交同一归档（幂等）=="
curl -s -X POST "$BASE/api/archives?shot_id=$SHOT&sha256=$SHA&sites=school-a,school-b,school-c" \
  -H 'Content-Type: application/octet-stream' --data-binary "@$WORK/frame.raw" \
  | jq_get "d['archive']['archive_id']+'  status='+d['archive']['status']"

echo "== 6. 开始撤掉 school-a 站（一次只撤一个）=="
curl -s -X POST "$BASE/api/archive-sites/school-a/decommission" \
  | jq_get "d['decommission']['state']+'  affected='+str(d['decommission']['affected_count'])"

echo "== 7. 分步推进撤站 =="
while : ; do
  OUT=$(curl -s -X POST "$BASE/api/archive-sites/school-a/decommission/advance" \
        -H 'Content-Type: application/json' -d '{"steps":1}')
  STATE=$(echo "$OUT" | jq_get "d['decommission']['state']")
  UNITS=$(echo "$OUT" | jq_get "d['decommission']['units_done']")
  PENDING=$(echo "$OUT" | jq_get "d['decommission']['pending_count']")
  echo "   state=$STATE units_done=$UNITS pending=$PENDING"
  [ "$STATE" = "done" ] && break
  [ "$STATE" = "blocked" ] && { echo "   被阻塞:"; echo "$OUT" | jq_get "d['decommission']['blocking']"; break; }
done

echo "== 8. 撤站完成后，原片仍可从两处剩余站点独立取回 =="
curl -s "$BASE/api/shots/$SHOT/archive" | jq_get "'   copies='+str([(c['site_id'],c['state']) for c in d['archive']['copies']])"
curl -s "$BASE/api/shots/$SHOT/archive/content" -o "$WORK/fetched2.raw"
cmp "$WORK/frame.raw" "$WORK/fetched2.raw" && echo "   撤站后取回内容仍一致"
(find "$WORK/sites/sites/school-a" -type f 2>/dev/null || true) | wc -l | xargs echo "   school-a 剩余文件数:"

echo "== 完成 =="
