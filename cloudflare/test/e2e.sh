#!/bin/bash
# e2e.sh — full behavioral check of cloudflare/worker.js served through the
# Node harness against the mock upstream. ~45 checks: all three client
# surfaces (stream + non-stream), suffix/thinking tables, tool schema
# sanitization, sigStore replay, auth/BYOK rotation/provider-flip/retry/
# salvage, passthrough, fakestream, CORS.
set -u
cd "$(dirname "$0")"
mkdir -p /tmp/render
B=http://127.0.0.1:9702
MOCK=http://127.0.0.1:9701
AUTH='Authorization: Bearer client-key-1'
CT='Content-Type: application/json'
pass=0; fail=0
check() { if [ "$2" = "1" ]; then echo "PASS: $1"; pass=$((pass+1)); else echo "FAIL: $1"; fail=$((fail+1)); fi; }

rcheck() { # name file python-expr over d (parsed response)
  if EXPR="$3" JFILE="$2" python3 -c 'import json,os,sys
d=json.load(open(os.environ["JFILE"]))
sys.exit(0 if eval(os.environ["EXPR"]) else 1)'; then
    check "$1" 1
  else
    check "$1" 0; head -c 300 "$2"; echo
  fi
}
lastcheck() { # name python-expr over b (last upstream request)
  curl -s -m 10 $MOCK/__last > /tmp/render/worker-last.json
  if EXPR="$2" python3 -c 'import json,os,sys
b=json.load(open("/tmp/render/worker-last.json"))
sys.exit(0 if eval(os.environ["EXPR"]) else 1)'; then
    check "$1" 1
  else
    check "$1" 0; python3 -m json.tool /tmp/render/worker-last.json | head -30
  fi
}

# start mock + harness, then WAIT until both answer (node cold start varies)
curl -s -m 2 $MOCK/__last > /dev/null 2>&1 || (node mock_upstream.mjs > /tmp/render/mock.log 2>&1 &)
curl -s -m 2 $B/health > /dev/null 2>&1 || (node harness.mjs > /tmp/render/harness.log 2>&1 &)
for i in $(seq 1 40); do
  curl -s -m 1 $MOCK/__last > /dev/null 2>&1 && curl -s -m 1 $B/health > /dev/null 2>&1 && break
  sleep 0.5
done

echo "=== A. health + models ==="
curl -s $B/health > /tmp/render/w.json
rcheck "health ok (unauthenticated, like the Go service)" /tmp/render/w.json 'd["ok"]==True and d["service"]=="byok-worker"'
curl -s $B/v1/models -H "$AUTH" > /tmp/render/w.json
rcheck "models list = 160 entries (20 models + 7 suffixes each)" /tmp/render/w.json 'len(d["data"])==160'
rcheck "models includes gemini-4-neon-xhigh" /tmp/render/w.json 'any(x["id"]=="gemini-4-neon-xhigh" for x in d["data"])'
check "models gated by API_KEYS" "$([ "$(curl -s -o /dev/null -w '%{http_code}' $B/v1/models)" = "401" ] && echo 1 || echo 0)"

echo "=== B. OpenAI chat — basics ==="
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "chat content" /tmp/render/w.json 'd["choices"][0]["message"]["content"]=="Hello from mock"'
rcheck "chat finish/usage" /tmp/render/w.json 'd["choices"][0]["finish_reason"]=="stop" and d["usage"]["prompt_tokens"]==11 and d["usage"]["total_tokens"]==18'
lastcheck "safety forced OFF (5 categories)" 'len(b["body"]["safetySettings"])==5 and all(s["threshold"]=="OFF" for s in b["body"]["safetySettings"])'
lastcheck "role mapping user turn" 'b["body"]["contents"][0]["role"]=="user" and b["body"]["contents"][0]["parts"][0]["text"]=="hi"'

curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}],"stream":true}' > /tmp/render/stream.txt
check "chat stream role + content + [DONE]" "$(grep -q '"role":"assistant"' /tmp/render/stream.txt && grep -q 'Hello ' /tmp/render/stream.txt && grep -q 'from mock' /tmp/render/stream.txt && grep -q '"finish_reason":"stop"' /tmp/render/stream.txt && grep -q '"total_tokens":18' /tmp/render/stream.txt && grep -q 'data: \[DONE\]' /tmp/render/stream.txt && echo 1 || echo 0)"

echo "=== C. thinking suffix tables ==="
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-4-neon-xhigh","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
lastcheck "neon-xhigh → thinkingLevel XHIGH" 'b["body"]["generationConfig"]["thinkingConfig"]=={"thinkingLevel":"XHIGH","includeThoughts":True}'
rcheck "xhigh surfaces reasoning_content" /tmp/render/w.json 'd["choices"][0]["message"]["reasoning_content"]=="mock reasoning"'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-4-neon-off","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
lastcheck "neon-off → clamp to LOW, no thoughts" 'b["body"]["generationConfig"]["thinkingConfig"]=={"thinkingLevel":"LOW","includeThoughts":False}'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-2.5-pro-high","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
lastcheck "2.5-pro-high → budget -1" 'b["body"]["generationConfig"]["thinkingConfig"]=={"thinkingBudget":-1,"includeThoughts":True}'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-2.5-pro-medium","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
lastcheck "2.5-pro-medium → budget 8192" 'b["body"]["generationConfig"]["thinkingConfig"]["thinkingBudget"]==8192'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-4-neon","messages":[{"role":"user","content":"hi"}],"reasoning_effort":"low"}' > /tmp/render/w.json
lastcheck "reasoning_effort body param → LOW" 'b["body"]["generationConfig"]["thinkingConfig"]["thinkingLevel"]=="LOW"'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-4-neon","messages":[{"role":"user","content":"hi"}],"reasoning_effort":"xhigh"}' > /tmp/render/w.json
lastcheck "reasoning_effort xhigh → XHIGH" 'b["body"]["generationConfig"]["thinkingConfig"]["thinkingLevel"]=="XHIGH"'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-bogus","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "unknown model 400" /tmp/render/w.json 'd["error"]["code"]==400'

echo "=== D. generation params ==="
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}],"stop":["END"],"max_tokens":50,"temperature":0.5,"top_p":0.9,"seed":7}' > /tmp/render/w.json
lastcheck "stop/maxTokens/temp/topP/seed mapped" 'b["body"]["generationConfig"]["stopSequences"]==["END"] and b["body"]["generationConfig"]["maxOutputTokens"]==50 and b["body"]["generationConfig"]["temperature"]==0.5 and b["body"]["generationConfig"]["topP"]==0.9 and b["body"]["generationConfig"]["seed"]==7'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}],"response_format":{"type":"json_object"}}' > /tmp/render/w.json
lastcheck "json_object → responseMimeType" 'b["body"]["generationConfig"]["responseMimeType"]=="application/json"'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}],"response_format":{"type":"json_schema","json_schema":{"name":"out","schema":{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]}}}}' > /tmp/render/w.json
lastcheck "json_schema sanitized (no dollar-schema, STRING types)" 'b["body"]["generationConfig"]["responseSchema"]["properties"]["answer"]["type"]=="STRING" and "$schema" not in json.dumps(b["body"]["generationConfig"]["responseSchema"])'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash-search","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
lastcheck "-search injects googleSearch" 'any("googleSearch" in t for t in b["body"]["tools"])'

echo "=== E. tools — plain + ZCode-style schemas ==="
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"weather?"}],"tools":[{"type":"function","function":{"name":"get_weather","parameters":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}}}]}' > /tmp/render/w.json
rcheck "tool_call returned (id/name/args/sig/finish)" /tmp/render/w.json 'd["choices"][0]["finish_reason"]=="tool_calls" and (lambda tc: tc["function"]["name"]=="get_weather" and json.loads(tc["function"]["arguments"])=={"city":"Paris"} and tc["thought_signature"]=="sig-abc")(d["choices"][0]["message"]["tool_calls"][0])'
lastcheck "plain tool schema sanitized" 'b["body"]["tools"][0]["functionDeclarations"][0]["parameters"]["properties"]["city"]["type"]=="STRING"'

curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"run it"}],"tools":[{"type":"function","function":{"name":"bash","description":"Run a shell command","parameters":{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","$defs":{"entry":{"type":"object","properties":{"path":{"type":"string"},"children":{"type":"array","items":{"$ref":"#/$defs/entry"}}}}},"properties":{"command":{"type":["string","null"],"minLength":1},"env":{"type":"object","additionalProperties":{"type":"string"},"propertyNames":{"pattern":"^[A-Z_]+$"}},"tree":{"$ref":"#/$defs/entry"},"limit":{"type":"integer","multipleOf":5,"exclusiveMinimum":0},"mode":{"const":"fast"},"tuple":{"type":"array","prefixItems":[{"type":"string"},{"type":"integer"}]}},"required":["command"]}}}]}' > /tmp/render/w.json
lastcheck "ZCode schema: dollar-schema/propertyNames/multipleOf stripped" 'not any(k in json.dumps(b["body"]) for k in ["$schema","propertyNames","multipleOf","exclusiveMinimum","$ref","$defs","prefixItems"])'
lastcheck "ZCode schema: union→STRING+nullable, const→enum, ref inlined, prefixItems→items" '(lambda t: t["properties"]["command"]["type"]=="STRING" and t["properties"]["command"].get("nullable")==True and t["properties"]["env"]["additionalProperties"]["type"]=="STRING" and t["properties"]["mode"]["enum"]==["fast"] and t["properties"]["tree"]["properties"]["path"]["type"]=="STRING" and t["properties"]["tuple"]["items"]["type"]=="STRING")(b["body"]["tools"][0]["functionDeclarations"][0]["parameters"])'

echo "=== F. tool_calls replay (sigStore) ==="
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"weather?"},{"role":"assistant","tool_calls":[{"id":"mockcall1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]},{"role":"tool","tool_call_id":"mockcall1","content":"{\"result\":\"raining\"}"}]}' > /tmp/render/w.json
rcheck "replay completed" /tmp/render/w.json 'd["choices"][0]["message"]["content"]=="Hello from mock"'
lastcheck "functionCall replayed WITH thoughtSignature" 'any(p.get("functionCall",{}).get("name")=="get_weather" and p.get("thoughtSignature")=="sig-abc" for c in b["body"]["contents"] for p in c["parts"])'
lastcheck "functionResponse structured" 'any(p.get("functionResponse",{}).get("name")=="get_weather" and p["functionResponse"]["response"]=={"result":"raining"} for c in b["body"]["contents"] for p in c["parts"])'

echo "=== G. content parts ==="
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":[{"type":"text","text":"look"},{"type":"image_url","image_url":{"url":"data:image/png;base64,aGVsbG8="}},{"type":"input_audio","input_audio":{"data":"AAAA","format":"wav"}}]}]}' > /tmp/render/w.json
lastcheck "image+audio inline parts" '(lambda p: p[1]["inlineData"]["mimeType"]=="image/png" and p[2]["inlineData"]["mimeType"]=="audio/wav")(b["body"]["contents"][0]["parts"])'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"a"},{"role":"system","content":"be brief"},{"role":"user","content":"b"}]}' > /tmp/render/w.json
lastcheck "mid-conversation system → [System note] user turn" 'any(c["role"]=="user" and c["parts"][0]["text"].startswith("[System note] be brief") for c in b["body"]["contents"])'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"start"},{"role":"assistant","content":"Once upon"}]}' > /tmp/render/w.json
lastcheck "trailing prefill → continuation user turn" 'b["body"]["contents"][-1]["role"]=="user" and "Continue the following assistant response" in b["body"]["contents"][-1]["parts"][0]["text"]'

echo "=== H. penalties + self-heal ==="
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}],"frequency_penalty":0.5,"presence_penalty":0.1}' > /tmp/render/w.json
rcheck "3.x penalties stripped client-side" /tmp/render/w.json 'd["choices"][0]["message"]["content"]=="Hello from mock"'
lastcheck "3.x upstream body has no penalties" '"frequencyPenalty" not in json.dumps(b["body"])'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-2.5-pro","messages":[{"role":"user","content":"hi"}],"frequency_penalty":0.5}' > /tmp/render/w.json
rcheck "2.5 penalty 400 → self-heal retry succeeds" /tmp/render/w.json 'd["choices"][0]["message"]["content"]=="Hello from mock"'
lastcheck "self-heal stripped penalties on retry" '"frequencyPenalty" not in json.dumps(b["body"])'

echo "=== I. Anthropic /v1/messages ==="
curl -s -m 20 $B/v1/messages -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","max_tokens":100,"messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "anthropic message shape" /tmp/render/w.json 'd["type"]=="message" and {"type":"text","text":"Hello from mock"} in d["content"] and d["stop_reason"]=="end_turn" and d["usage"]["input_tokens"]==11 and d["usage"]["output_tokens"]==7 and d["id"].startswith("msg_byok_")'
curl -s -m 20 $B/v1/messages -H "$AUTH" -H "$CT" -d '{"model":"gemini-4-neon","max_tokens":100,"thinking":{"type":"enabled","budget_tokens":16384},"messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "anthropic thinking budget → HIGH + thinking block" /tmp/render/w.json 'd["content"][0]["type"]=="thinking" and d["content"][1]["text"]=="Hello from mock"'
lastcheck "anthropic thinking → thinkingLevel HIGH" 'b["body"]["generationConfig"]["thinkingConfig"]["thinkingLevel"]=="HIGH"'
curl -s -m 20 $B/v1/messages -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","max_tokens":100,"stream":true,"messages":[{"role":"user","content":"hi"}]}' > /tmp/render/ant.txt
check "anthropic stream event sequence" "$([ "$(grep -c 'event: message_start' /tmp/render/ant.txt)" != "0" ] && [ "$(grep -c 'event: ping' /tmp/render/ant.txt)" != "0" ] && [ "$(grep -c '"type":"text_delta","text":"Hello "' /tmp/render/ant.txt)" != "0" ] && [ "$(grep -c 'event: message_delta' /tmp/render/ant.txt)" != "0" ] && [ "$(grep -c 'event: message_stop' /tmp/render/ant.txt)" != "0" ] && echo 1 || echo 0)"
curl -s -m 20 $B/v1/messages/count_tokens -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","system":"hello world","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "count_tokens char/4" /tmp/render/w.json 'd["input_tokens"]==3'

echo "=== J. OpenAI /v1/responses ==="
curl -s -m 20 $B/v1/responses -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","input":"hi","instructions":"be brief"}' > /tmp/render/w.json
rcheck "responses object shape" /tmp/render/w.json 'd["object"]=="response" and d["output_text"]=="Hello from mock" and d["status"]=="completed" and d["usage"]["input_tokens"]==11 and any(o["type"]=="message" and o["content"][0]["type"]=="output_text" for o in d["output"]) and d["id"].startswith("resp_byok_")'
lastcheck "responses instructions → systemInstruction" 'b["body"]["systemInstruction"]["parts"][0]["text"]=="be brief"'
curl -s -m 20 $B/v1/responses -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","input":"hi","stream":true}' > /tmp/render/resp.txt
check "responses stream sequence" "$([ "$(grep -c 'event: response.created' /tmp/render/resp.txt)" != "0" ] && [ "$(grep -c 'response.output_text.delta' /tmp/render/resp.txt)" != "0" ] && [ "$(grep -c 'event: response.completed' /tmp/render/resp.txt)" != "0" ] && grep -q '"output_text":"Hello from mock"' /tmp/render/resp.txt && echo 1 || echo 0)"

echo "=== K. Gemini passthrough ==="
curl -s -m 20 -X POST "$B/v1beta/models/gemini-3.5-flash:generateContent" -H "$AUTH" -H "$CT" -d '{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}' > /tmp/render/w.json
rcheck "passthrough JSON" /tmp/render/w.json 'any(p.get("text")=="Hello from mock" for p in d["candidates"][0]["content"]["parts"])'
lastcheck "passthrough safety injected + model path" 'len(b["body"]["safetySettings"])==5 and b["model"]=="gemini-3.5-flash"'
curl -s -m 20 -X POST "$B/gemini/gemini-3.5-flash:streamGenerateContent?alt=sse" -H "$AUTH" -H "$CT" -d '{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}' > /tmp/render/gs.txt
check "passthrough SSE relay" "$([ "$(grep -c 'from mock' /tmp/render/gs.txt)" != "0" ] && [ "$(grep -c 'data: ' /tmp/render/gs.txt)" -ge 3 ] && echo 1 || echo 0)"
curl -s -m 20 -X POST "$B/v1beta/models/gemini-3.5-flash:countTokens" -H "$AUTH" -H "$CT" -d '{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}' > /tmp/render/w.json
rcheck "countTokens passthrough" /tmp/render/w.json 'd["totalTokens"]==42'
lastcheck "countTokens strips generationConfig" '"generationConfig" not in b["body"]'

echo "=== L. auth / BYOK / retry ladder ==="
curl -s -m 20 $B/v1/chat/completions -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "no key → 401 (API_KEYS set)" /tmp/render/w.json 'd["error"]["code"]==401'
curl -s -m 20 $B/v1/chat/completions -H 'Authorization: Bearer wrong-key' -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "wrong client key → 401" /tmp/render/w.json 'd["error"]["code"]==401'
curl -s -m 20 $B/v1/chat/completions -H 'Authorization: Bearer AQ.mykey' -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "BYOK key works (bypasses client gate)" /tmp/render/w.json 'd["choices"][0]["message"]["content"]=="Hello from mock"'
lastcheck "BYOK key forwarded verbatim" 'b["keyHeader"]=="AQ.mykey"'
curl -s -m 20 $B/v1/chat/completions -H 'x-api-key: AQ.altchannel' -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
lastcheck "x-api-key channel forwarded" 'b["keyHeader"]=="AQ.altchannel"'
curl -s -m 20 $B/v1/chat/completions -H 'Authorization: Bearer AQ.deadkey,AQ.alivekey' -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "multi-key BYOK rotates past dead key" /tmp/render/w.json 'd["choices"][0]["message"]["content"]=="Hello from mock"'
lastcheck "rotation landed on AQ.alivekey" 'b["keyHeader"]=="AQ.alivekey"'
# Cross-request round-robin: three sequential requests with a 3-key BYOK
# credential must advance through the key ring (NOT sticky on one key).
# Robust to any starting offset: asserts consecutive hits follow the ring
# rr1 -> rr2 -> rr3 -> rr1 cyclically.
rr_all=1
prev=""
for i in 1 2 3; do
  curl -s -m 20 $B/v1/chat/completions -H 'Authorization: Bearer AQ.rr1,AQ.rr2,AQ.rr3' -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
  curl -s -m 10 $MOCK/__last > /tmp/render/worker-last.json
  if ! EXPR="b[\"keyHeader\"].startswith(\"AQ.rr\")" python3 -c 'import json,os,sys
b=json.load(open("/tmp/render/worker-last.json"))
sys.exit(0 if eval(os.environ["EXPR"]) else 1)'; then
    rr_all=0; break
  fi
  cur=$(python3 -c 'import json; print(json.load(open("/tmp/render/worker-last.json"))["keyHeader"])')
  if [ -n "$prev" ]; then
    ok=0
    case "$prev:$cur" in
      "AQ.rr1:AQ.rr2"|"AQ.rr2:AQ.rr3"|"AQ.rr3:AQ.rr1") ok=1;;
    esac
    [ "$ok" = "1" ] || { rr_all=0; echo "  (rr break: $prev -> $cur)"; }
  fi
  prev="$cur"
done
check "multi-key BYOK round-robins across requests (cyclic ring)" "$rr_all"
curl -s -m 20 $B/v1/chat/completions -H 'Authorization: Bearer AQ.retry-me' -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "429 retried to 200" /tmp/render/w.json 'd["choices"][0]["message"]["content"]=="Hello from mock"'
curl -s -m 20 $B/v1/chat/completions -H 'Authorization: Bearer AQ.wrongprov' -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "wrong-provider 403 auto-flipped" /tmp/render/w.json 'd["choices"][0]["message"]["content"]=="Hello from mock"'
lastcheck "flip landed on ai-studio route" 'b["path"].startswith("/v1beta/models/")'
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"please SALVAGE this"}]}' > /tmp/render/w.json
rcheck "503-with-answer salvaged as 200" /tmp/render/w.json 'd["choices"][0]["message"]["content"]=="Salvaged completion"'

echo "=== L2. last-request trace ==="
curl -s -m 20 $B/v1/chat/completions -H 'Authorization: Bearer AQ.tracekey1' -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
rcheck "trace: request completes" /tmp/render/w.json 'd["choices"][0]["message"]["content"]=="Hello from mock"'
curl -s -m 10 $B/health > /tmp/render/h.json
rcheck "trace: /health carries last_requests" /tmp/render/h.json 'len(d["last_requests"])>0'
rcheck "trace: key=vr:last4, chunks=1, outcome=ok, status=200" /tmp/render/h.json 'd["last_requests"][0]["key"]=="vr:key1" and d["last_requests"][0]["chunks"]==1 and d["last_requests"][0]["outcome"]=="ok" and d["last_requests"][0]["status"]==200 and d["last_requests"][0]["attempts"]>=1'
curl -s -m 20 -N $B/v1/chat/completions -H 'Authorization: Bearer AQ.tracekey1' -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}],"stream":true}' > /tmp/render/sse.txt
curl -s -m 10 $B/health > /tmp/render/h.json
rcheck "trace: stream surface, chunks>1" /tmp/render/h.json 'd["last_requests"][0]["stream"]==True and d["last_requests"][0]["chunks"]>1 and d["last_requests"][0]["outcome"]=="ok"'
curl -s -m 20 $B/v1/chat/completions -H 'Authorization: Bearer AIzaTraceKey99' -H "$CT" -d '{"model":"gemini-3.5-flash","messages":[{"role":"user","content":"hi"}]}' > /tmp/render/w.json
curl -s -m 10 $B/health > /tmp/render/h.json
rcheck "trace: ai-studio key label ai:last4" /tmp/render/h.json 'd["last_requests"][0]["key"]=="ai:ey99"'

echo "=== M. method/CORS + fakestream ==="
check "GET /v1/messages → 405 (auth runs first, like the Go service)" "$([ "$(curl -s -o /dev/null -w '%{http_code}' $B/v1/messages -H "$AUTH")" = "405" ] && echo 1 || echo 0)"
check "GET /v1/responses → 405" "$([ "$(curl -s -o /dev/null -w '%{http_code}' $B/v1/responses -H "$AUTH")" = "405" ] && echo 1 || echo 0)"
check "keyless GET → 401 (auth gate before method check)" "$([ "$(curl -s -o /dev/null -w '%{http_code}' $B/v1/messages)" = "401" ] && echo 1 || echo 0)"
PREFLIGHT=$(curl -s -i -X OPTIONS $B/v1/chat/completions -H 'Origin: https://example.com' -H 'Access-Control-Request-Method: POST')
check "CORS preflight 204 + allow-origin" "$(echo "$PREFLIGHT" | grep -qi 'HTTP/1.1 204' && echo "$PREFLIGHT" | grep -qi 'access-control-allow-origin: \*' && echo 1 || echo 0)"
curl -s -m 20 $B/v1/chat/completions -H "$AUTH" -H "$CT" -d '{"model":"gemini-3.5-flash-fakestream-2sec-ww","stream":true,"messages":[{"role":"user","content":"hi"}]}' > /tmp/render/fs.txt
check "fakestream paced replay (word deltas) + [DONE]" "$([ "$(grep -c '"content":"' /tmp/render/fs.txt)" -ge 3 ] && grep -q '"content":"Hello "' /tmp/render/fs.txt && grep -q '"content":"mock"' /tmp/render/fs.txt && grep -q 'data: \[DONE\]' /tmp/render/fs.txt && echo 1 || echo 0)"

echo ""
echo "RESULT: $pass passed, $fail failed"
exit $fail
