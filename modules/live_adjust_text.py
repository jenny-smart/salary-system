"""
從現有的文字紀錄解析加減時，給即時試算用（新的時數調整單上線前的過渡）。

來源：
  A. 訂單的「加收註記」「待退註記」（客服處理完寫回系統），例：專員回報減時2人1小時
  B. 內勤工作表單「專員收現」回報類別含「加減時」的列：
     J「顧客類別加減時」例：一般客減時 3人2小時；舊格式只有 I「實際起迄服務時間」例：09-15（6H)

套用規則（每張單取一筆：A 優先，沒有才用 B）：
  - 有「N人M小時」：N＝該單專員數 → 全部 ±M；文字裡點名的專員剛好 N 位 → 那幾位 ±M；
    來源是專員收現且 N＝1 → 回報的專員 ±M；其他無法判斷 → 不套用，列入待確認。
  - 每人時數寫明（靜怡2小時/宥霖3.5小時；名字可只寫名）→ 照寫的時數。
  - 只有實際時數（6H、6小時）：整張單改成該時數（只用在專員收現，備註不用）。
  - 「服務前」「異動」「轉平日／轉週末」的備註不是現場加減時，略過。
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Tuple

from modules.live_estimate import parse_date, parse_number, split_staff

NUM = r"(\d+(?:\.\d+)?)"
CN_NUM = {"一": 1, "兩": 2, "二": 2, "三": 3, "四": 4, "五": 5, "半": 0.5}
SKIP_WORDS = ("服務前", "異動", "轉平日", "轉週末", "取消")


def _num(s: str) -> float:
    s = s.strip()
    if s in CN_NUM:
        return float(CN_NUM[s])
    return parse_number(s)


def parse_people_hours(text: str) -> Optional[Tuple[int, int, float]]:
    """回傳 (正負號, 人數, 時數)；找不到 N人M小時 回傳 None。"""
    t = str(text or "")
    m = re.search(r"(加|減)時?\s*(\d+|[一兩二三四五])\s*人\s*(\d+(?:\.\d+)?|[一兩二三四五半])\s*(小時|小|H|h|hr)", t)
    if not m:
        m2 = re.search(r"(\d+|[一兩二三四五])\s*人\s*(\d+(?:\.\d+)?|[一兩二三四五半])\s*(小時|小|H|h|hr)", t)
        sign = re.search(r"(加|減)時", t)
        if not (m2 and sign):
            m3 = re.search(r"(\d+|[一兩二三四五])\s*人\s*(\d+)\s*分", t)
            if m3 and sign:
                return (1 if sign.group(1) == "加" else -1, int(_num(m3.group(1))), _num(m3.group(2)) / 60)
            return None
        return (1 if sign.group(1) == "加" else -1, int(_num(m2.group(1))), _num(m2.group(2)))
    return (1 if m.group(1) == "加" else -1, int(_num(m.group(2))), _num(m.group(3)))


def parse_actual_hours(text: str) -> Optional[float]:
    """「09-15（6H)」「(7小時)」「共三小」→ 實際時數；取最後一個。"""
    t = str(text or "")
    hits = re.findall(r"(\d+(?:\.\d+)?|[一兩二三四五六七八九])\s*(?:H|h|hr|hrs|小時|小)(?![a-z])", t)
    if not hits:
        return None
    v = hits[-1]
    return float({"六": 6, "七": 7, "八": 8, "九": 9}.get(v, _num(v)))


@dataclass
class Order:
    order_no: str
    date: object
    customer: str
    staff: List[str]
    hours: float
    notes: str = ""


@dataclass
class AdjustResult:
    adjustments: Dict[Tuple[str, str], float] = field(default_factory=dict)
    applied: List[list] = field(default_factory=list)      # 訂單、日期、來源、原文、套用結果
    unresolved: List[list] = field(default_factory=list)   # 訂單或回報、日期、來源、原文、原因


def _norm(s: str) -> str:
    return re.sub(r"\s+", "", str(s or ""))


def parse_named_hours(text: str, staff: List[str]) -> Dict[str, float]:
    """「靜怡2小時/宥霖3.5小時」「黃柏維2.5小時＋士誠3.5小時」→ {全名: 時數}。
    名字可以只寫名（士誠→劉士誠）；對不到或對到多位專員的就不算。"""
    out: Dict[str, float] = {}
    for token, h in re.findall(r"([\u4e00-\u9fff]{2,4}?)\s*(\d+(?:\.\d+)?)\s*(?:小時|小|H|h)", str(text or "")):
        hits = [s for s in staff if s == token or s.endswith(token) or token.endswith(s)]
        if len(hits) == 1:
            out[hits[0]] = float(h)
    return out


def _apply(order: Order, text: str, source: str, reporter: str, res: AdjustResult,
           hint: Optional[Tuple[int, int, float]] = None, quiet: bool = False) -> bool:
    ph = parse_people_hours(text) or hint
    if ph:
        sign, n, h = ph
        named = [s for s in order.staff if s and s in text]
        if n == len(order.staff):
            who = order.staff
        elif len(named) == n:
            who = named
        elif source == "專員收現" and n == 1 and reporter in order.staff:
            who = [reporter]
        else:
            if not quiet:
                res.unresolved.append([order.order_no, f"{order.date:%Y/%m/%d}", source, text,
                                       f"{n}人但該單有{len(order.staff)}位專員，無法判斷是誰"])
            return False
        for s in who:
            res.adjustments[(order.order_no, s)] = max(order.hours + sign * h, 0)
        res.applied.append([order.order_no, f"{order.date:%Y/%m/%d}", source, text,
                            f"{'、'.join(who)} {order.hours:g}→{max(order.hours + sign * h, 0):g}小時"])
        return True
    m = re.search(r"(加|減)時\s*(\d+(?:\.\d+)?|[一兩二三四五半])\s*(小時|小|H|h)", text)
    if m:
        sign, h = (1 if m.group(1) == "加" else -1), _num(m.group(2))
        named = [s for s in order.staff if s and s in text]
        who = named or order.staff
        for s in who:
            res.adjustments[(order.order_no, s)] = max(order.hours + sign * h, 0)
        res.applied.append([order.order_no, f"{order.date:%Y/%m/%d}", source, text,
                            f"{'、'.join(who)} {order.hours:g}→{max(order.hours + sign * h, 0):g}小時"
                            + ("" if named else "（沒寫人數，推定全部）")])
        return True
    if source == "專員收現":
        actual = parse_actual_hours(text)
        if actual is not None and actual != order.hours:
            for s in order.staff:
                res.adjustments[(order.order_no, s)] = actual
            res.applied.append([order.order_no, f"{order.date:%Y/%m/%d}", source, text,
                                f"全部 {order.hours:g}→{actual:g}小時（依實際起迄時間）"])
            return True
    res.unresolved.append([order.order_no, f"{order.date:%Y/%m/%d}", source, text, "看不出加減幾人幾小時"])
    return False


def derive_adjustments(orders: Iterable[Order], cash_rows: Iterable[dict]) -> AdjustResult:
    """cash_rows：{reporter, date, customer, category, reason, actual_time, adjust}（專員收現）"""
    res = AdjustResult()
    orders = [o for o in orders if o.staff]
    done = set()
    # A. 訂單備註
    pending_note: Dict[str, Tuple[str, Tuple[int, int, float]]] = {}
    for o in orders:
        note = o.notes
        named = parse_named_hours(note, o.staff)
        if len(named) >= 2 or (named and len(o.staff) == 1):
            # 每人時數寫明（例：靜怡2小時/宥霖3.5小時）→ 直接用
            for name, h in named.items():
                res.adjustments[(o.order_no, name)] = h
            res.applied.append([o.order_no, f"{o.date:%Y/%m/%d}", "加收／退款備註", note,
                                "、".join(f"{k} {o.hours:g}→{v:g}小時" for k, v in named.items())])
            done.add(o.order_no)
            continue
        if not re.search(r"(加|減)時", note) or any(w in note for w in SKIP_WORDS):
            continue
        ph = parse_people_hours(note)
        if not ph:
            continue
        if _apply(o, note, "加收／退款備註", "", res, quiet=True):
            done.add(o.order_no)
        else:
            pending_note[o.order_no] = (note, ph)   # 人數對不上：等專員收現看是誰回報
    # B. 專員收現
    by_day: Dict[object, List[Order]] = {}
    for o in orders:
        by_day.setdefault(o.date, []).append(o)
    seen = set()
    first = min((o.date for o in orders), default=None)
    last = max((o.date for o in orders), default=None)
    for r in cash_rows:
        if "加減時" not in str(r.get("category", "")):
            continue
        d = parse_date(r.get("date"))
        if d is None or first is None or d < first or d > last:
            continue   # 不在這次試算的日期範圍
        text = " ".join(str(r.get(k, "")) for k in ("adjust", "reason", "actual_time")).strip()
        key = (d, r.get("reporter"), _norm(r.get("customer")), text)
        if key in seen:          # 同一筆重複送出
            continue
        seen.add(key)
        cands = [o for o in by_day.get(d, []) if r.get("reporter") in o.staff]
        if len(cands) > 1:
            cands = [o for o in cands if _norm(o.customer) == _norm(r.get("customer"))] or cands
        if len(cands) != 1:
            res.unresolved.append(["", f"{d:%Y/%m/%d}", "專員收現", f"{r.get('reporter')}／{r.get('customer')}：{text}",
                                   "找不到對應訂單" if not cands else "同一天有多張單對不上"])
            continue
        o = cands[0]
        if o.order_no in done:
            continue
        # 加減時文字只看 J＋I（原因欄常有「減時1小」這種，J 沒寫人數時才用原因補）
        main = f"{r.get('adjust', '')} {r.get('actual_time', '')}"
        if not parse_people_hours(main) and parse_people_hours(r.get("reason", "")):
            main = f"{r.get('adjust', '')} {r.get('reason', '')}"
        hint = None
        if o.order_no in pending_note and not parse_people_hours(main):
            main = f"{pending_note[o.order_no][0]}（{r.get('reporter')}回報）"
            hint = pending_note[o.order_no][1]
        if _apply(o, main.strip(), "專員收現", r.get("reporter", ""), res, hint=hint):
            done.add(o.order_no)
            pending_note.pop(o.order_no, None)
    by_no = {o.order_no: o for o in orders}
    for no, (note, ph) in pending_note.items():
        o = by_no[no]
        res.unresolved.append([no, f"{o.date:%Y/%m/%d}", "加收／退款備註", note,
                               f"{ph[1]}人但該單有{len(o.staff)}位專員，也沒有專員收現可對，無法判斷是誰"])
    return res
