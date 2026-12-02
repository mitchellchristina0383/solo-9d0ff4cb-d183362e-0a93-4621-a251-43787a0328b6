"""通过 HTTP 演示退池流程与定时续租演练，供人工验收与记录实测结果。

用法：先启动服务（python app.py），再执行
    python tests/http_demo.py http://127.0.0.1:8000
"""
import http.cookiejar
import re
import sys
import threading
import time
import urllib.parse
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

# flash 消息依赖会话 cookie；单线程顺序演示共用一个 opener
JAR = http.cookiejar.CookieJar()
OPENER = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(JAR))


def post(path, **data):
    req = urllib.request.Request(
        BASE + path, data=urllib.parse.urlencode(data).encode(), method="POST")
    html = OPENER.open(req, timeout=30).read().decode()
    return re.findall(r'<div class="flash (\w+)">(.*?)</div>', html, re.S), html


def get():
    return OPENER.open(BASE + "/", timeout=30).read().decode()


def clock_text(html):
    m = re.search(r'演练时钟<br><b class="mono">([^<]+)</b>', html)
    return m.group(1)


def epoch(text):
    return int(time.mktime(time.strptime(text, "%Y-%m-%dT%H:%M:%S")))


def show(title, result):
    print("[%s] %s" % (title, result))


def main():
    show("reset", post("/reset")[0])
    show("pool", post("/pool", pool_start="192.0.2.1", pool_size="12",
                      lease_seconds="600")[0])
    show("apply 5", post("/device/apply", client="dev-a", ip="192.0.2.5")[0])
    show("confirm 5", post("/device/confirm", client="dev-a", ip="192.0.2.5")[0])
    show("reserve 7", post("/reserve", ip="192.0.2.7", client="static-7")[0])

    now = epoch(clock_text(get()))
    # 租约 600 秒后到期，交接时刻取 60 秒 -> 应被拒并列出 192.0.2.5
    show("plan(too early handover)",
         post("/retire/plan", retire_start="192.0.2.4", retire_end="192.0.2.8",
              handover=time.strftime("%Y-%m-%dT%H:%M:%S",
                                     time.localtime(now + 60)))[0])

    show("tick 700", post("/tick", seconds="700")[0])
    now = epoch(clock_text(get()))
    show("plan(ok)",
         post("/retire/plan", retire_start="192.0.2.4", retire_end="192.0.2.8",
              handover=time.strftime("%Y-%m-%dT%H:%M:%S",
                                     time.localtime(now + 60)))[0])
    show("old reservation confirm",
         post("/device/confirm", client="static-7", ip="192.0.2.7")[0])
    show("outside apply", post("/device/apply", client="out", ip="192.0.2.1")[0])
    show("outside confirm", post("/device/confirm", client="out", ip="192.0.2.1")[0])
    show("outside renew", post("/device/renew", client="out", ip="192.0.2.1")[0])
    show("handover before clock", post("/retire/handover")[0])
    show("tick 60", post("/tick", seconds="60")[0])
    show("handover", post("/retire/handover")[0])
    html = get()
    print("[page] 已交接:", "已交接" in html,
          "| 旧预留已失效:", "已失效" in html)

    # 并发：区间外续租 vs 已完成的交接（不应互相破坏）
    results = []

    def renew_loop():
        results.append(post("/device/renew", client="out", ip="192.0.2.1")[0])

    def tick_loop():
        results.append(post("/tick", seconds="10")[0])

    ts = [threading.Thread(target=renew_loop), threading.Thread(target=tick_loop)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    show("concurrent outside renew + tick", results)

    drill_walkthrough()


def drill_walkthrough():
    """定时续租演练：启用、断线错过 1/2、恢复后 7/8 续租、重排、到期结束。"""
    print("\n===== 定时续租演练 =====")
    show("reset", post("/reset")[0])
    show("pool lease=600", post("/pool", pool_start="192.0.2.1", pool_size="12",
                                lease_seconds="600")[0])
    show("apply+confirm 192.0.2.5",
         post("/device/apply", client="dev-a", ip="192.0.2.5")[0])
    show("confirm", post("/device/confirm", client="dev-a",
                         ip="192.0.2.5")[0])
    show("start drill", post("/drill/start", client="dev-a",
                             ip="192.0.2.5")[0])
    html = get()
    m = re.search(r"1/2</td>\s*<td class=\"mono\">([^<]+)</td>", html)
    half_text = m.group(1) if m else "?"
    m7 = re.search(r"7/8</td>\s*<td class=\"mono\">([^<]+)</td>", html)
    seven_text = m7.group(1) if m7 else "?"
    print("[page] 计划 1/2 续租时刻:", half_text, "| 7/8 续租时刻:", seven_text)

    # 单次快进超过两小时应被拒
    show("tick 7201 rejected", post("/tick", seconds="7201")[0])

    show("disconnect", post("/drill/link", connected="0")[0])
    show("tick 300 (1/2 断线失败)", post("/tick", seconds="300")[0])
    html = get()
    print("[page] 最近自动续租:",
          re.search(r"最近自动续租：(.*?)</div>", html, re.S).group(1)[:120]
          .replace("\n", " "))
    show("reconnect", post("/drill/link", connected="1")[0])
    show("tick 225 (7/8 连通续租)", post("/tick", seconds="225")[0])
    html = get()
    print("[page] 续租后新排期数（待执行）:", html.count(">待执行<"))
    print("[page] 原地址可用徽章:", "可用" in html)

    # 跨时点大步快进：一次办完途中所有到点尝试（每次续租都会延长并继续重排）
    show("tick 1000 cross-timepoint", post("/tick", seconds="1000")[0])
    html = get()
    print("[page] 大步快进后演练仍在续期中（进行中）:",
          "演练 #1 进行中" in html)
    print("[page] 续租后新排期数（待执行）:", html.count(">待执行<"))

    # 让演练真正结束：断开后两个尝试都失败，时钟越过到期时刻 -> 到期结束
    show("disconnect again", post("/drill/link", connected="0")[0])
    show("tick 1500 to expiry", post("/tick", seconds="1500")[0])
    html = get()
    end = re.search(r"原因 <b>(.*?)</b>", html)
    print("[page] 演练已结束:", "演练 #1 已结束" in html,
          "| 结束原因:", end.group(1) if end else "?")
    print("[page] 原地址是否还可用徽章为不可用:",
          ("不可用" in html) and ("可用</span>" not in html))

    # 原地址重新发给同一终端：旧演练不能续它（地址显示已易主）
    show("re-apply same ip", post("/device/apply", client="dev-a",
                                  ip="192.0.2.5")[0])
    show("re-confirm same ip", post("/device/confirm", client="dev-a",
                                    ip="192.0.2.5")[0])
    show("tick 500", post("/tick", seconds="500")[0])
    html = get()
    print("[page] 旧演练仍为已结束且显示已易主:",
          ("演练 #1 已结束" in html) and ("已易主" in html))
    # 旧演练结束后可以对新租约开新演练
    show("start new drill on regranted lease",
         post("/drill/start", client="dev-a", ip="192.0.2.5")[0])
    html = get()
    print("[page] 出现演练 #2:", "演练 #2 进行中" in html)


if __name__ == "__main__":
    main()
