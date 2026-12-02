"""
即時試算 vs 正式結算 比對（驗證用，不動期別檔）。

試算：用該期的原始訂單匯出（{期別}訂單-{地區}；-2 加上同月 -1，人工改時數之前）＋調薪資料＋期別檔的
      03新人實境／04新人實習，照 live_estimate 規則重算。
結算：期別檔「清潔承攬」薪資表 2001～2027 列。下半月（-2）的薪資表是整個月累計，
      所以 -2 比對整個月（1 日～月底）。
差異：再用訂單編號比對原始匯出 vs 清潔訂單 的時數、服務專員，列出人工調整過的單。
結果寫到 LemonSalarySystem「試算比對-{地區}-{期別}」。

python -m modules.live_estimate_compare --region 台北 --period 202611-2
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
from typing import Dict, List

from modules.live_estimate import CATEGORIES, build_estimates, parse_date, parse_number, split_staff
from modules.live_estimate_runner import (
    MASTER_SHEET_ID, OTHER_LABELS, PROJECT_PRICE, TZ, read_cleanup, read_rates, read_region_ids,
)

ROWS = {"場次": 2001, "實境": 2002, "實習": 2003, "平日": 2006, "晚間": 2007, "週末": 2008, "小計": 2027}


def month_range(period: str):
    y, m, half = int(period[:4]), int(period[4:6]), period[-1]
    first = date(y, m, 1)
    last = (first.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
    return (first, first.replace(day=15)) if half == "1" else (first, last)


def find_file(drive_files, title):
    for f in drive_files:
        if f["name"] == title:
            return f["id"]
    raise FileNotFoundError(title)


def order_rows(ws, start, end) -> Dict[str, dict]:
    b, e, hij, m, y, ah, ap, ay, bd = ws.batch_get(
        ["B2:B", "E2:E", "H2:J", "M2:M", "Y2:Y", "AH2:AH", "AP2:AP", "AY2:AY", "BD2:BD"])
    n = max(len(b), len(hij))
    pad = lambda rows: rows + [[]] * (n - len(rows))
    b, e, hij, m, y, ah, ap, ay, bd = map(pad, (b, e, hij, m, y, ah, ap, ay, bd))
    out = {}
    for i in range(n):
        no = (b[i] or [""])[0].strip()
        item = (e[i] or [""])[0]
        if not no or any(l in item for l in OTHER_LABELS) or "清潔" not in item:
            continue
        if str((y[i] or [""])[0]).replace(",", "").strip() == PROJECT_PRICE:
            continue
        if str((bd[i] or [""])[0]).strip():
            continue
        h = (hij[i] or []) + ["", "", ""]
        d = parse_date(h[0])
        if d is None or d < start or d > end:
            continue
        key = no
        k = 2
        while key in out:            # 同訂單編號多列（拆單）
            key = f"{no}#{k}"; k += 1
        out[key] = dict(order_no=no, date=d, slot=h[1], hours=h[2],
                        customer=(m[i] or [""])[0], staff=(ah[i] or [""])[0],
                        notes=f"{(ap[i] or [''])[0]} {(ay[i] or [''])[0]}".strip())
    return out


def clean_order_rows(ws) -> Dict[str, dict]:
    rows = ws.get("A1:AH")
    out = {}
    for r in rows[1:]:
        r = r + [""] * 34
        no = r[1].strip()
        if not no:
            continue
        key = no
        k = 2
        while key in out:
            key = f"{no}#{k}"; k += 1
        out[key] = dict(date=r[7], slot=r[8], hours=r[9], staff=r[33])
    return out


def trainee_rows(ws) -> List[dict]:
    out = []
    for r in ws.get("A2:K"):
        r = r + [""] * 11
        if r[2].strip() and parse_date(r[4]):
            out.append(dict(name=r[2].strip(), date=parse_date(r[4]), hours=r[10]))
    return out


def run(region: str, period: str, with_adjust: bool = True, log=print):
    from modules.auth import get_jenny_gspread_client, get_jenny_drive_service
    gc = get_jenny_gspread_client()
    drive = get_jenny_drive_service()
    start, end = month_range(period)
    if period.endswith("-2"):
        start = start.replace(day=1)
    ids = read_region_ids(gc, region)

    def by_title(title):
        res = drive.files().list(
            q=f"name='{title}' and mimeType='application/vnd.google-apps.spreadsheet' and trashed=false",
            fields="files(id,name)", pageSize=5).execute().get("files", [])
        if not res:
            raise FileNotFoundError(title)
        return gc.open_by_key(res[0]["id"])

    settle = by_title(f"{period}清潔承攬-{region}")
    salary = gc.open_by_key(ids["salary_id"])

    # 期別訂單匯出只有半個月；-2 的薪資表是整月累計，要把 -1、-2 兩份合起來
    raw_orders: Dict[str, dict] = {}
    halves = [f"{period[:6]}-1", period] if period.endswith("-2") else [period]
    for p_ in halves:
        part = order_rows(by_title(f"{p_}訂單-{region}").sheet1, start, end)
        for k, v in part.items():
            key, n = k, 2
            while key in raw_orders:
                key = f"{v['order_no']}#{n}"; n += 1
            raw_orders[key] = v
    rates = read_rates(salary, period[:6], log)
    interns = trainee_rows(settle.worksheet("04新人實習"))
    trainees = trainee_rows(settle.worksheet("03新人實境"))
    adj = None
    if with_adjust:
        from modules.live_adjust_text import Order, derive_adjustments
        cash = gc.open_by_key(ids["allowance_id"]).worksheet("專員收現").get("C2:J")
        cash_rows = [dict(reporter=(r + [""] * 8)[0].strip(), date=(r + [""] * 8)[1], customer=(r + [""] * 8)[2],
                          category=(r + [""] * 8)[4], reason=(r + [""] * 8)[5], actual_time=(r + [""] * 8)[6],
                          adjust=(r + [""] * 8)[7]) for r in cash]
        orders_ = [Order(v["order_no"], v["date"], v["customer"], split_staff(v["staff"]),
                         parse_number(v["hours"]), v.get("notes", "")) for v in raw_orders.values()]
        adj = derive_adjustments(orders_, cash_rows)
        log(f"加減時：套用 {len(adj.applied)} 筆、待確認 {len(adj.unresolved)} 筆")
    est = build_estimates(raw_orders.values(), rates, interns, trainees, read_cleanup(gc), start, end,
                          adj.adjustments if adj else None)
    log(f"{region} {period}（{start:%m/%d}～{end:%m/%d}）：原始訂單 {len(raw_orders)}、實習 {len(interns)}、實境 {len(trainees)}")

    sal = settle.worksheet("薪資表")
    names = sal.get("L1:EZ1")[0]
    block = sal.get("L2001:EZ2027")

    def settled(row, i):
        r = block[row - 2001] if row - 2001 < len(block) else []
        return parse_number(r[i]) if i < len(r) else 0.0

    intern_cnt = {}
    for r in interns:
        intern_cnt[r["name"]] = intern_cnt.get(r["name"], 0) + 1

    head = ["專員"]
    for k in ("場次", "實境", "實習", "平日", "晚間", "週末", "小計"):
        head += [f"試算{k}", f"結算{k}"]
    head += ["承攬費差額（結算－試算）"]
    out = [head]
    diff_people = 0
    total_est = total_set = 0.0
    for i, name in enumerate(names):
        name = name.strip()
        if not name:
            continue
        e = est.get(name)
        got = {
            "場次": (e.session_count - intern_cnt.get(name, 0)) if e else 0,
            "實境": e.trainee_hours if e else 0, "實習": e.intern_hours if e else 0,
            "平日": e.hours["平日"] if e else 0, "晚間": e.hours["晚間"] if e else 0,
            "週末": e.hours["週末"] if e else 0, "小計": round(e.amount()) if e else 0,
        }
        row = [name]
        for k in ("場次", "實境", "實習", "平日", "晚間", "週末", "小計"):
            row += [got[k], settled(ROWS[k], i)]
        d = settled(2027, i) - got["小計"]
        row.append(d)
        total_est += got["小計"]; total_set += settled(2027, i)
        if abs(d) > 0.5:
            diff_people += 1
        out.append(row)
    out.append(["合計"] + [""] * 12 + [total_est, total_set, total_set - total_est])

    # 訂單層級差異
    clean = clean_order_rows(settle.worksheet("清潔訂單"))
    od = [["訂單編號", "服務日期", "服務時間", "原始時數", "結算時數", "原始服務專員", "結算服務專員", "差異"]]
    for key in sorted(set(raw_orders) | set(clean)):
        a, b = raw_orders.get(key), clean.get(key)
        if a and not b:
            od.append([key, f"{a['date']:%Y/%m/%d}", a["slot"], a["hours"], "", a["staff"], "", "只在原始訂單"])
        elif b and not a:
            if parse_number(b["hours"]) or b["staff"].strip():
                od.append([key, b["date"], b["slot"], "", b["hours"], "", b["staff"], "只在清潔訂單"])
        else:
            dh = parse_number(a["hours"]) != parse_number(b["hours"])
            ds = sorted(split_staff(a["staff"])) != sorted(split_staff(b["staff"]))
            if dh or ds:
                od.append([key, f"{a['date']:%Y/%m/%d}", a["slot"], a["hours"], b["hours"], a["staff"], b["staff"],
                           "、".join(x for x, f in (("時數", dh), ("專員", ds)) if f)])
    log(f"承攬費不同 {diff_people} 人；試算 {total_est:,.0f}、結算 {total_set:,.0f}；訂單差異 {len(od) - 1} 筆")

    master = gc.open_by_key(MASTER_SHEET_ID)
    title = f"試算比對-{region}-{period}"
    try:
        ws = master.worksheet(title); ws.clear()
    except Exception:
        ws = master.add_worksheet(title, rows=len(out) + len(od) + 20, cols=max(len(head), 8))
    need = len(out) + len(od) + 5
    if ws.row_count < need:
        ws.add_rows(need - ws.row_count)
    stamp = datetime.now(TZ).strftime("%Y/%m/%d %H:%M")
    extra = []
    if adj:
        extra = ([[""], ["已套用的加減時（加收／退款備註、專員收現）"], ["訂單編號", "服務日期", "來源", "原文", "套用"]]
                 + adj.applied
                 + [[""], ["無法自動套用、要人工確認"], ["訂單編號", "服務日期", "來源", "原文", "原因"]]
                 + adj.unresolved)
    if ws.row_count < need + len(extra):
        ws.add_rows(need + len(extra) - ws.row_count)
    ws.update("A1", [[f"{region} {period}（{start:%m/%d}～{end:%m/%d}）試算 vs 結算　{stamp}"]] + out
              + [[""], ["人工調整過的訂單（原始匯出 vs 清潔訂單）"]] + od + extra, value_input_option="USER_ENTERED")
    ws.freeze(rows=2, cols=1)
    log(f"已寫入「{title}」")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--region", default="台北")
    p.add_argument("--period", required=True)
    a = p.parse_args()
    run(a.region, a.period)


if __name__ == "__main__":
    main()
