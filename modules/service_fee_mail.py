"""承攬費通知信：同步各區「YYYY承攬服務費mail」試算表。"""

from __future__ import annotations

import datetime as dt
import re
from typing import Callable, Iterable, Optional

import gspread

from modules.auth import (
    get_drive_service,
    get_gspread_client,
    get_jenny_drive_service,
    get_jenny_gspread_client,
)
from modules.master_sheet import MASTER_SHEET_ID, record_execution
from modules.year_root import cfg_for_period, root_for_period


PERIOD_RE = re.compile(r"^(\d{6})-([12])$")
DEPOSIT_RE = re.compile(r"^(\d{6}-[12])工具包押金$")
DRIVE_FILE_ID_RE = re.compile(r"/d/([A-Za-z0-9_-]+)")


def _emit(log, message: str) -> None:
    if log is None:
        return
    if callable(log):
        log(message)
    elif hasattr(log, "append"):
        log.append(message)


def _region_ids(gc, region: str) -> dict:
    rows = gc.open_by_key(MASTER_SHEET_ID).worksheet("地區設定").get_all_values()
    if not rows:
        return {}
    headers = [str(v).strip() for v in rows[0]]
    for row in rows[1:]:
        values = dict(zip(headers, row))
        if str(values.get("name", "")).strip() == region:
            return values
    return {}


def _find_period_file(root_id: str, period: str, label: str, region: str) -> str:
    drive = get_drive_service()
    root_id = root_for_period(drive, root_id, period)
    folders = drive.files().list(
        q=(
            f"'{root_id}' in parents and name='{period}' "
            "and mimeType='application/vnd.google-apps.folder' and trashed=false"
        ),
        fields="files(id,name,modifiedTime)",
        pageSize=100,
        supportsAllDrives=True,
        includeItemsFromAllDrives=True,
    ).execute().get("files", [])
    if not folders:
        return ""
    if len(folders) > 1:
        ids = "、".join(str(item.get("id", "")) for item in folders)
        raise ValueError(f"期別資料夾「{period}」有 {len(folders)} 份：{ids}")

    safe_region = region.replace("區", "").strip()
    name = f"{period}{label}-{safe_region}"
    files = drive.files().list(
        q=f"'{folders[0]['id']}' in parents and name='{name}' and trashed=false",
        fields="files(id,name,modifiedTime)",
        pageSize=100,
        supportsAllDrives=True,
        includeItemsFromAllDrives=True,
    ).execute().get("files", [])
    if len(files) > 1:
        ids = "、".join(str(item.get("id", "")) for item in files)
        raise ValueError(f"同名檔案「{name}」有 {len(files)} 份：{ids}")
    return files[0]["id"] if files else ""


def _drive_file_name(drive, link: str) -> str:
    match = DRIVE_FILE_ID_RE.search(str(link or ""))
    if not match:
        raise ValueError(f"無法從 Drive 連結取得檔案 ID：{link}")
    metadata = drive.files().get(
        fileId=match.group(1),
        fields="id,name",
        supportsAllDrives=True,
    ).execute()
    name = str(metadata.get("name", "") or "").strip()
    if not name:
        raise ValueError(f"Drive 檔案名稱為空：{match.group(1)}")
    return name


def _previous_period(period: str) -> str:
    m = PERIOD_RE.fullmatch(str(period).strip())
    if not m:
        raise ValueError(f"期別格式錯誤：{period!r}，應為 YYYYMM-1 或 YYYYMM-2")

    yyyymm, half = m.groups()
    year = int(yyyymm[:4])
    month = int(yyyymm[4:6])

    if half == "2":
        return f"{year:04d}{month:02d}-1"

    if month == 1:
        year -= 1
        month = 12
    else:
        month -= 1
    return f"{year:04d}{month:02d}-2"


def _sheet_or_none(ss: gspread.Spreadsheet, title: str):
    try:
        return ss.worksheet(title)
    except gspread.WorksheetNotFound:
        return None


def _copy_period_sheet(mail_ss: gspread.Spreadsheet, period: str, log=None):
    current = _sheet_or_none(mail_ss, period)
    if current is not None:
        _emit(log, f"目前期別工作表已存在：{period}，直接重整")
        return current

    previous = _previous_period(period)
    src = _sheet_or_none(mail_ss, previous)
    if src is None:
        raise gspread.WorksheetNotFound(
            f"找不到上個期別工作表「{previous}」，無法建立「{period}」"
        )

    ws = mail_ss.duplicate_sheet(
        source_sheet_id=src.id,
        new_sheet_name=period,
    )
    _emit(log, f"已複製 {previous} → {period}")
    return ws


def _pairs_with_service(
    ss: gspread.Spreadsheet,
    sheet_name: str,
    drive,
    include_service=False,
):
    ws = _sheet_or_none(ss, sheet_name)
    if ws is None:
        return []

    if include_service:
        rows = ws.get("B2:I", value_render_option="UNFORMATTED_VALUE") or []
        out = []
        for r in rows:
            name = str(r[0]).strip() if len(r) > 0 and r[0] is not None else ""
            link = r[3] if len(r) > 3 else ""
            service = str(r[7]).strip() if len(r) > 7 and r[7] is not None else ""
            if name and str(link).strip():
                out.append((name, link, service, _drive_file_name(drive, link)))
        return out

    rows = ws.get("B2:E", value_render_option="UNFORMATTED_VALUE") or []
    out = []
    for r in rows:
        name = str(r[0]).strip() if len(r) > 0 and r[0] is not None else ""
        link = r[3] if len(r) > 3 else ""
        if name and str(link).strip():
            out.append((name, link, _drive_file_name(drive, link)))
    return out


def _only_current_period(rows, period: str, label: str, log=None):
    """
    只保留 PDF 檔名以本期期別開頭的列（檔名為每列最後一欄）。
    PDF產出若還留著上一期的連結（例如下半月檔案沿用上半月內容、
    本期尚未結算或產出 PDF），不會被寄出。
    """
    kept, skipped = [], []
    for row in rows:
        file_name = str(row[-1] or "").strip()
        (kept if file_name.startswith(f"{period} ") else skipped).append(row)
    if skipped:
        _emit(
            log,
            f"⚠️ {label} 有 {len(skipped)} 筆不是 {period} 的檔案，已排除："
            + "、".join(f"{r[0]}（{r[-1]}）" for r in skipped[:10])
            + "；請確認本期是否已完成結算與 PDF 產出",
        )
    return kept


def _contiguous_names(ws: gspread.Worksheet, range_name: str) -> list[str]:
    """由起始列往下取連續姓名，遇第一個空白即停止。"""
    rows = ws.get(range_name, value_render_option="UNFORMATTED_VALUE") or []
    names = []
    for row in rows:
        name = str(row[0]).strip() if row and row[0] is not None else ""
        if not name:
            break
        names.append(name)
    return names


def _service_label(raw: str) -> str:
    text = str(raw or "").strip()
    if "水洗" in text:
        return "水洗"
    if "家電" in text:
        return "家電"
    return "其他服務"


def _replace_cleaning_text_for_other_rows(
    ws: gspread.Worksheet,
    start_row: int,
    other_rows,
    period: str,
    log=None,
):
    """把其他承攬列 D/E 中的「清潔」替換為水洗 / 家電 / 其他服務。"""
    if not other_rows:
        return

    end_row = start_row + len(other_rows) - 1
    formula_rows = ws.get(
        f"D{start_row}:E{end_row}",
        value_render_option="FORMULA",
    ) or []
    display_rows = ws.get(
        f"D{start_row}:E{end_row}",
        value_render_option="FORMATTED_VALUE",
    ) or []

    updates = []
    for i, (name, _link, raw_service, _file_name) in enumerate(other_rows):
        row_num = start_row + i
        label = _service_label(raw_service)

        for j, col in ((1, "E"),):
            formula = ""
            if i < len(formula_rows) and j < len(formula_rows[i]):
                formula = str(formula_rows[i][j] or "")

            if formula.startswith("="):
                if "清潔" in formula:
                    value = formula.replace("清潔", label)
                else:
                    value = formula
            else:
                shown = ""
                if i < len(display_rows) and j < len(display_rows[i]):
                    shown = str(display_rows[i][j] or "")
                if "清潔" in shown:
                    value = shown.replace("清潔", label)
                else:
                    value = f"{period} 檸檬家事｜{label}承攬服務費_{name}"

            updates.append({"range": f"{col}{row_num}", "values": [[value]]})

    if updates:
        ws.spreadsheet.values_batch_update({
            "valueInputOption": "USER_ENTERED",
            "data": [
                {"range": f"'{ws.title}'!{u['range']}", "values": u["values"]}
                for u in updates
            ],
        })
    _emit(log, f"其他承攬通知文字已依服務類型更新：{len(other_rows)} 列")


def _setup_mail_sheet(mail_ss: gspread.Spreadsheet, roster_id: str, period: str, log=None):
    ws = mail_ss.worksheet("mail")
    ws.update_cell(1, 1, roster_id)
    yyyymm = period[:6]
    formula = (
        f'=CHOOSECOLS('
        f'IMPORTRANGE(A1,"{yyyymm}專員名冊!B2:I120"),'
        f'1,8)'
    )
    ws.update_cell(2, 1, formula)
    _emit(log, f"mail!A1 已設定 roster_id；A2 已更新 {yyyymm} 專員名冊公式")


def _fill_a_column(ws: gspread.Worksheet, last_row: int, log=None) -> int:
    """
    A 欄（email 公式）補到 B 欄最後一列非空白為止。

    工作表是從上一期複製來的，A 欄公式只到上一期名單長度；本期名單較長時，
    把 A 欄現有的公式往下複製到空白格（相對參照會自動調整）。
    已有內容（公式或手填 email）的格子不動；A 欄若是 ARRAYFORMULA 則不需補。
    回傳補上的格數。
    """
    if last_row < 2:
        return 0

    a_rows = ws.get(f"A2:A{last_row}", value_render_option="FORMULA") or []
    a_vals = [
        str(a_rows[i][0]).strip() if i < len(a_rows) and a_rows[i] else ""
        for i in range(last_row - 1)
    ]

    if any("ARRAYFORMULA" in v.upper() for v in a_vals if v.startswith("=")):
        return 0

    template_row = next(
        (i + 2 for i, v in enumerate(a_vals) if v.startswith("=")), None
    )
    if template_row is None:
        # 本期範圍內沒有公式，往下找上一期留下的公式當範本
        more = ws.get(f"A{last_row + 1}:A{last_row + 300}", value_render_option="FORMULA") or []
        for i, r in enumerate(more):
            if r and str(r[0]).strip().startswith("="):
                template_row = last_row + 1 + i
                break

    blank_runs = []
    start = None
    for i, v in enumerate(a_vals):
        row = i + 2
        if not v:
            start = row if start is None else start
        elif start is not None:
            blank_runs.append((start, row - 1))
            start = None
    if start is not None:
        blank_runs.append((start, last_row))

    if not blank_runs:
        return 0
    if template_row is None:
        _emit(log, f"⚠️ {ws.title} A 欄沒有可複製的公式，{sum(e - s + 1 for s, e in blank_runs)} 列 email 空白，請手動補")
        return 0

    requests = [
        {
            "copyPaste": {
                "source": {
                    "sheetId": ws.id,
                    "startRowIndex": template_row - 1,
                    "endRowIndex": template_row,
                    "startColumnIndex": 0,
                    "endColumnIndex": 1,
                },
                "destination": {
                    "sheetId": ws.id,
                    "startRowIndex": s - 1,
                    "endRowIndex": e,
                    "startColumnIndex": 0,
                    "endColumnIndex": 1,
                },
                "pasteType": "PASTE_FORMULA",
            }
        }
        for s, e in blank_runs
    ]
    ws.spreadsheet.batch_update({"requests": requests})
    filled = sum(e - s + 1 for s, e in blank_runs)
    _emit(log, f"{ws.title} A 欄已補公式 {filled} 列（至第 {last_row} 列）")
    return filled


def _write_period_rows(
    period_ws: gspread.Worksheet,
    period: str,
    cleaning_rows,
    project_rows,
    other_rows,
    log=None,
):
    period_ws.update_cell(1, 4, "")  # D1：D2:D 已是含期別的檔名（不含 .pdf）
    # 已寄出的發送狀態（F:K）依「姓名＋檔名」保留，重新同步不會清掉、也不會錯位
    kept_status = {}
    for r in period_ws.get("B2:K", value_render_option="FORMATTED_VALUE") or []:
        r = list(r) + [""] * (10 - len(r))
        if str(r[0]).strip() and any(str(v).strip() for v in r[4:10]):
            kept_status[(str(r[0]).strip(), str(r[2]).strip())] = r[4:10]
    period_ws.batch_clear(["B2:K"])

    data = []
    data.extend([[name, link, file_name] for name, link, file_name in cleaning_rows])
    data.extend([[name, link, file_name] for name, link, file_name in project_rows])
    data.extend([
        [name, link, file_name]
        for name, link, _service, file_name in other_rows
    ])

    # 通知信 D 欄只顯示檔名，不影響 Drive 上的 PDF 檔案名稱。
    for row in data:
        row[2] = re.sub(r"(?i)\.pdf$", "", row[2])
        row.append(row[2])  # E 欄與 D 欄使用相同檔名。

    if data:
        period_ws.update(
            f"B2:E{1 + len(data)}",
            data,
            value_input_option="USER_ENTERED",
        )
        status_rows = [kept_status.get((row[0], row[2]), [""] * 6) for row in data]
        if any(any(v for v in r) for r in status_rows):
            period_ws.update(f"F2:K{1 + len(data)}", status_rows, value_input_option="RAW")
            _emit(log, f"保留已寄出狀態 {sum(1 for r in status_rows if r[0])} 筆")
        _fill_a_column(period_ws, 1 + len(data), log=log)

    written_names = period_ws.get(
        "B2:B", value_render_option="FORMATTED_VALUE"
    ) or []
    written_count = sum(
        1 for row in written_names if row and str(row[0]).strip()
    )
    if written_count != len(data):
        raise RuntimeError(
            f"通知信數量不符：應為 {len(data)} 筆，實際寫入 {written_count} 筆"
        )

    cleaning_count = len(cleaning_rows)
    project_count = len(project_rows)
    other_count = len(other_rows)
    _emit(
        log,
        f"{period} 通知名單完成並核對：清潔 {cleaning_count}、專案 {project_count}、其他 {other_count}，共 {written_count} 筆",
    )
    return len(data)


def _deposit_source_rows(cleaning_ss: gspread.Spreadsheet):
    ws = cleaning_ss.worksheet("場次時數薪資總表")
    rows = ws.get("A121:B", value_render_option="UNFORMATTED_VALUE") or []
    out = []
    for r in rows:
        a = str(r[0]).strip() if len(r) > 0 and r[0] is not None else ""
        b = str(r[1]).strip() if len(r) > 1 and r[1] is not None else ""
        if a or b:
            out.append((a, b))
    return out


def _period_sort_key(period: str):
    m = PERIOD_RE.fullmatch(period)
    if not m:
        return (-1, -1, -1)
    yyyymm, half = m.groups()
    return (int(yyyymm[:4]), int(yyyymm[4:6]), int(half))


def _latest_deposit_sheet(mail_ss: gspread.Spreadsheet, current_period: str):
    candidates = []
    current_key = _period_sort_key(current_period)
    for ws in mail_ss.worksheets():
        m = DEPOSIT_RE.fullmatch(ws.title)
        if not m:
            continue
        p = m.group(1)
        key = _period_sort_key(p)
        if key < current_key:
            candidates.append((key, ws))
    if not candidates:
        return None
    candidates.sort(key=lambda x: x[0], reverse=True)
    return candidates[0][1]


def _ensure_deposit_sheet(mail_ss: gspread.Spreadsheet, period: str, log=None):
    title = f"{period}工具包押金"
    current = _sheet_or_none(mail_ss, title)
    if current is not None:
        _emit(log, f"工具包押金工作表已存在：{title}，直接重整")
        return current

    src = _latest_deposit_sheet(mail_ss, period)
    if src is None:
        raise gspread.WorksheetNotFound("找不到最近一期「期別工具包押金」工作表")

    ws = mail_ss.duplicate_sheet(
        source_sheet_id=src.id,
        new_sheet_name=title,
    )
    _emit(log, f"已複製工具包押金工作表 {src.title} → {title}")
    return ws


def _next_month_tenth(period: str) -> dt.date:
    year = int(period[:4])
    month = int(period[4:6])
    if month == 12:
        return dt.date(year + 1, 1, 10)
    return dt.date(year, month + 1, 10)


def _previous_business_day(day: dt.date, log=None) -> dt.date:
    """
    10 日若為週末或台灣國定假日，往前移至最近工作日。
    若環境未安裝 holidays，仍至少處理六日。
    """
    tw_holidays = set()
    try:
        import holidays  # requirements 建議加入 holidays
        tw = holidays.country_holidays("TW", years=[day.year])
        tw_holidays = set(tw.keys())
    except Exception:
        _emit(log, "⚠️ holidays 套件未啟用，例假日僅先依六日判斷")

    result = day
    while result.weekday() >= 5 or result in tw_holidays:
        result -= dt.timedelta(days=1)
    return result


def _deposit_amount(region: str, log=None):
    name = str(region or "").replace("區", "").strip()
    amounts = {
        "台北": 2000,
        "桃園": 2000,
        "新竹": 2000,
        "台中": 1500,
    }
    amount = amounts.get(name)
    if amount is None:
        _emit(log, f"⚠️ {region} 未設定工具包押金金額，E欄將留空")
    return amount


def _sync_tool_deposit(
    mail_ss: gspread.Spreadsheet,
    cleaning_ss: gspread.Spreadsheet,
    period: str,
    region: str,
    log=None,
) -> int:
    rows = _deposit_source_rows(cleaning_ss)
    if not rows:
        _emit(log, "PDF產出第121列起無資料，略過工具包押金")
        return 0

    existed = _sheet_or_none(mail_ss, f"{period}工具包押金") is not None
    ws = _ensure_deposit_sheet(mail_ss, period, log=log)
    # 已寄出的押金通知狀態（G:L）依姓名保留；剛從上一期複製來的狀態一律清掉
    kept_status = {}
    if existed:
        for r in ws.get("B2:L", value_render_option="FORMATTED_VALUE") or []:
            r = list(r) + [""] * (11 - len(r))
            if str(r[0]).strip() and str(r[5]).strip():
                kept_status[str(r[0]).strip()] = r[5:11]
    ws.batch_clear(["B2:C", "G2:L"])

    due = _previous_business_day(_next_month_tenth(period), log=log)
    due_text = due.strftime("%Y/%m/%d")
    amount = _deposit_amount(region, log=log)

    values = [
        [a, b, due_text, "" if amount is None else amount]
        for a, b in rows
    ]
    ws.update(
        f"B2:E{1 + len(values)}",
        values,
        value_input_option="USER_ENTERED",
    )
    status_rows = [kept_status.get(str(a).strip(), [""] * 6) for a, _b in rows]
    if any(r[0] for r in status_rows):
        ws.update(f"G2:L{1 + len(values)}", status_rows, value_input_option="RAW")
    _fill_a_column(ws, 1 + len(values), log=log)
    _emit(log, f"工具包押金完成：{len(values)} 筆，日期 {due_text}")
    return len(values)


def sync_service_fee_mail(
    root_folder_id: str,
    period: str,
    region: str,
    mail_id: str = "",
    roster_id: str = "",
    cleaning_file_id: str = "",
    other_file_id: str = "",
    log=None,
) -> int:
    """
    承攬費通知信主流程。

    1. 依地區 mail_id 開啟承攬服務費 mail
    2. mail!A1/A2 更新 roster_id 與當月名冊 IMPORTRANGE
    3. 複製前一期工作表為目前期別；D1 清空；清 B2:K（已寄出的 F:K 依姓名＋檔名保留）
    4. 依序寫入 清潔PDF、專案PDF、其他承攬PDF 的姓名/連結
    5. 其他承攬列依 I 欄服務名稱把「清潔」改為水洗/家電/其他服務

    工具包押金已獨立為 sync_tool_deposit（「工具包押金前置作業」）。
    """
    # Service Account：主控表、清潔承攬、其他承攬
    gc = get_gspread_client()

    # Jenny OAuth：各區「YYYY承攬服務費mail」
    # mail_id 試算表可能沒有分享給 Service Account，因此必須用 Jenny 本人權限。
    mail_gc = get_jenny_gspread_client()

    # 呼叫端傳入的 ID 也要依期別年度換檔（避免 2027 期別仍寫入 2026 mail／名冊）
    cfg = dict(_region_ids(gc, region))
    if str(mail_id or "").strip():
        cfg["mail_id"] = str(mail_id).strip()
    if str(roster_id or "").strip():
        cfg["roster_id"] = str(roster_id).strip()
    cfg = cfg_for_period(cfg, period)

    mail_id = str(cfg.get("mail_id", "") or "").strip()
    roster_id = str(cfg.get("roster_id", "") or "").strip()
    if not mail_id:
        raise ValueError(f"【{region}】地區設定 mail_id 為空")
    if not roster_id:
        raise ValueError(f"【{region}】地區設定 roster_id 為空")

    cleaning_file_id = cleaning_file_id or _find_period_file(
        root_folder_id, period, "清潔承攬", region
    )
    other_file_id = other_file_id or _find_period_file(
        root_folder_id, period, "其他承攬", region
    )
    if not cleaning_file_id:
        raise FileNotFoundError(f"找不到 {period}清潔承攬-{region}")

    _emit(log, f"▶ 承攬費通知信 {region} {period} 開始")

    mail_ss = mail_gc.open_by_key(mail_id)
    cleaning_ss = gc.open_by_key(cleaning_file_id)
    other_ss = gc.open_by_key(other_file_id) if other_file_id else None
    drive = get_jenny_drive_service()

    _emit(log, f"清潔承攬來源：{cleaning_ss.title}（ID={cleaning_file_id}）")
    if other_ss is not None:
        _emit(log, f"其他承攬來源：{other_ss.title}（ID={other_file_id}）")

    _setup_mail_sheet(mail_ss, roster_id, period, log=log)

    cleaning_rows = _pairs_with_service(cleaning_ss, "PDF產出", drive)
    project_rows = _pairs_with_service(cleaning_ss, "專案PDF產出", drive)
    other_rows = (
        _pairs_with_service(other_ss, "PDF產出", drive, include_service=True)
        if other_ss is not None else []
    )

    cleaning_rows = _only_current_period(cleaning_rows, period, "清潔PDF", log)
    project_rows = _only_current_period(project_rows, period, "專案PDF", log)
    other_rows = _only_current_period(other_rows, period, "其他承攬PDF", log)

    period_ws = _copy_period_sheet(mail_ss, period, log=log)
    total = _write_period_rows(
        period_ws,
        period,
        cleaning_rows,
        project_rows,
        other_rows,
        log=log,
    )

    # 舊打卡鍵保留，另新增本功能總打卡。
    record_execution(region, period, "清潔承攬mail", len(cleaning_rows) + len(project_rows))
    record_execution(region, period, "其他承攬mail", len(other_rows))
    record_execution(region, period, "承攬費通知信", total)

    _emit(
        log,
        f"✅ 承攬費通知信完成：通知 {total} 筆（工具包押金請另外執行「工具包押金前置作業」）",
    )
    return total


def sync_tool_deposit(
    root_folder_id: str,
    period: str,
    region: str,
    mail_id: str = "",
    cleaning_file_id: str = "",
    log=None,
) -> int:
    """
    工具包押金前置作業（從承攬費通知信前置作業獨立出來）。

    讀 清潔承攬「場次時數薪資總表」A121:B 的押金名單，
    建立／重整各區 mail 試算表的「{期別}工具包押金」工作表
    （沒有就複製最近一期；已寄出的 G:L 狀態依姓名保留）。
    名單為空時不建立工作表，打卡 0 筆。
    """
    gc = get_gspread_client()
    mail_gc = get_jenny_gspread_client()

    cfg = dict(_region_ids(gc, region))
    if str(mail_id or "").strip():
        cfg["mail_id"] = str(mail_id).strip()
    cfg = cfg_for_period(cfg, period)
    mail_id = str(cfg.get("mail_id", "") or "").strip()
    if not mail_id:
        raise ValueError(f"【{region}】地區設定 mail_id 為空")

    cleaning_file_id = cleaning_file_id or _find_period_file(
        root_folder_id, period, "清潔承攬", region
    )
    if not cleaning_file_id:
        raise FileNotFoundError(f"找不到 {period}清潔承攬-{region}")

    _emit(log, f"▶ 工具包押金前置作業 {region} {period} 開始")
    mail_ss = mail_gc.open_by_key(mail_id)
    cleaning_ss = gc.open_by_key(cleaning_file_id)
    _emit(log, f"清潔承攬來源：{cleaning_ss.title}（ID={cleaning_file_id}）")

    count = _sync_tool_deposit(mail_ss, cleaning_ss, period, region, log=log)
    record_execution(region, period, "工具包押金前置作業", count)
    _emit(log, f"✅ 工具包押金前置作業完成：{count} 筆")
    return count
