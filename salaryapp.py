"""
Lemon Clean 薪資系統主控
"""

import os
import streamlit as st
import yaml
from datetime import date, datetime, timedelta, time as dt_time
from zoneinfo import ZoneInfo
from modules.period_utils import get_auto_period, is_first_half
from modules.year_root import cfg_for_period

st.set_page_config(
    page_title="Lemon Clean 薪資系統",
    page_icon="🍋",
    layout="centered"
)

st.markdown("""
<style>
  .stApp { background: #f4f8fc; }
  #MainMenu, footer, header { visibility: hidden; }
  .app-title {
    font-size: 1.4rem; font-weight: 700; color: #0a4b6e;
    letter-spacing: 1px; text-align: center; margin-bottom: 16px;
  }
  .card {
    background: white; border-radius: 20px; padding: 16px 20px;
    margin-bottom: 14px; box-shadow: 0 4px 12px rgba(0,32,48,0.06);
    border: 1px solid #e2edf2;
  }
  .card-title {
    font-size: 0.95rem; font-weight: 700; color: #164a5e;
    margin-bottom: 12px; padding-bottom: 8px;
    border-bottom: 1.5px solid #e7f0f5;
  }
  .field-label { color: #2a5770; font-weight: 600; font-size: 0.75rem; margin-bottom: 4px; }
  .stButton > button {
    background: #1f6c9e !important; color: white !important;
    border: none !important; border-radius: 40px !important;
    font-weight: 600 !important; font-size: 0.9rem !important;
  }
  .stButton > button:hover { background: #135b84 !important; }
  .log-box {
    background: #0c2835; color: #d7ecf5; border-radius: 20px;
    padding: 14px 16px; margin-bottom: 14px;
    font-family: 'Courier New', monospace; border: 1px solid #254f60;
  }
  .log-header {
    display: flex; justify-content: space-between; align-items: center;
    margin-bottom: 10px; color: #b0d1dd; font-size: 0.8rem;
    padding-bottom: 8px; border-bottom: 1px solid #2c5a6a;
  }
  .log-scroll { max-height: 300px; overflow-y: auto; }
  .log-entry {
    padding: 4px 0; border-bottom: 1px solid #1c4452;
    font-size: 0.75rem; color: #cde3ec; line-height: 1.4;
  }
  .log-entry.success { color: #6ee7b7; }
  .log-entry.error   { color: #fca5a5; }
  .log-entry.warning { color: #fcd34d; }
  .region-card {
    background: #f8fcff; border-radius: 16px; padding: 12px 14px;
    margin-bottom: 10px; border: 1px solid #d9eaf2;
  }
  .badge-ok  { background: #2a8c5a; color: white; padding: 2px 8px; border-radius: 20px; font-size: 0.65rem; }
  .badge-err { background: #dc2626; color: white; padding: 2px 8px; border-radius: 20px; font-size: 0.65rem; }
  .detail-row { font-size: 0.75rem; color: #3e6c87; margin: 3px 0; }
</style>
""", unsafe_allow_html=True)


# ═══════════════════════════════════════════════════════════
# █ 區塊1：設定讀寫（永久化：Google Sheet 優先，config.yaml 僅作備援）
# ═══════════════════════════════════════════════════════════
# 目的：地區設定一旦儲存後，不會因為更新程式、重新部署、container 重啟而遺失。
# 儲存位置優先順序：
#   1) config.yaml 的 master_sheet_id（目前主控表 LemonSalarySystem）
#   2) st.secrets["CONFIG_SHEET_ID"] 或環境變數 CONFIG_SHEET_ID 指定的 Google Sheet
#   3) config.yaml 的 config_sheet_id / settings_spreadsheet_id（舊版相容）
#   4) config.yaml 僅作本機備援
# 注意：
#   不再自動搜尋 / 建立「Lemon Clean 系統設定」。
#   新增、編輯、刪除地區仍透過畫面操作，儲存時寫回主控表。
CONFIG_PATH = "config.yaml"
CONFIG_SHEET_NAME = "Lemon Clean 系統設定"
REGION_SHEET_NAME = "地區設定"
SCHEDULE_SHEET_NAME = "排程設定"
REGION_HEADERS = ["name", "root_folder_id", "allowance_id", "salary_id", "roster_id", "mail_id"]
# H/I 欄：承攬費申報目的地。G 欄（元大承攬費）不由本程式管理，讀寫時一律跳過。
CONTRACT_REPORT_HEADERS = ["contract_report_id", "contract_report_sheet"]
# J 欄：各地區營收總表目的地；G 欄及 H:I 既有設定均保留。
REVENUE_SUMMARY_HEADERS = ["revenue_summary_id"]
SCHEDULE_HEADERS = ["key", "value"]


def _safe_secret(key: str, default=None):
    """安全讀取 Streamlit secrets；本機未設定 secrets 時不噴錯。"""
    try:
        return st.secrets.get(key, default)
    except Exception:
        return default


def _load_yaml_backup() -> dict:
    """讀取本機 config.yaml 備援；檔案不存在或格式錯誤時回傳預設值。"""
    try:
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
            if not isinstance(data, dict):
                return {"regions": [], "schedule": {}}
            data.setdefault("regions", [])
            data.setdefault("schedule", {})
            # 舊版 config.yaml 以 {地區名稱: 設定} 儲存；UI 使用 list[dict]。
            if isinstance(data["regions"], dict):
                data["regions"] = [
                    {
                        "name": name,
                        "root_folder_id": cfg.get("root_folder_id", ""),
                        "allowance_id": cfg.get("allowance_id", cfg.get("billing_sheet_id", "")),
                        "salary_id": cfg.get("salary_id", cfg.get("salary_sheet_id", "")),
                        "roster_id": cfg.get("roster_id", cfg.get("roster_sheet_id", "")),
                        "mail_id": cfg.get("mail_id", ""),
                    }
                    for name, cfg in data["regions"].items()
                    if isinstance(cfg, dict)
                ]
            return data
    except FileNotFoundError:
        return {"regions": [], "schedule": {}}
    except Exception:
        return {"regions": [], "schedule": {}}


def _save_yaml_backup(cfg: dict):
    """保留本機備份；即使失敗也不能影響主流程。"""
    try:
        with open(CONFIG_PATH, "w", encoding="utf-8") as f:
            yaml.dump(cfg, f, allow_unicode=True, default_flow_style=False)
    except Exception:
        pass


def _build_sheets_service():
    """建立 Google Sheets API v4 client。"""
    import googleapiclient.discovery
    import google.auth.transport.requests
    from modules.auth import get_credentials

    creds = get_credentials()
    if not getattr(creds, "token", None) or not creds.valid:
        try:
            creds.refresh(google.auth.transport.requests.Request())
        except Exception:
            pass
    return googleapiclient.discovery.build(
        "sheets", "v4", credentials=creds, cache_discovery=False
    )


def _get_config_sheet_id_from_local_or_secret(local_cfg: dict) -> str | None:
    """
    優先使用主控表 ID。

    你的 config.yaml 目前使用：
        master_sheet_id: "..."

    因此這裡必須先讀 master_sheet_id，否則程式會以為沒有指定永久設定表，
    接著走到搜尋 / 建立 Google Sheet 的舊流程，導致 Drive 空間已滿時一直警告。
    """
    import os

    candidates = [
        local_cfg.get("master_sheet_id"),          # 新版：主控表 LemonSalarySystem
        _safe_secret("CONFIG_SHEET_ID"),           # Streamlit secrets 相容
        _safe_secret("config_sheet_id"),
        os.environ.get("CONFIG_SHEET_ID"),         # 環境變數相容
        local_cfg.get("config_sheet_id"),          # 舊版相容
        local_cfg.get("settings_spreadsheet_id"),  # 舊版相容
    ]
    for val in candidates:
        val = str(val).strip() if val else ""
        if val:
            return val
    return None


def _find_or_create_config_spreadsheet(local_cfg: dict) -> str:
    """
    取得永久設定 Google Sheet ID。

    修正版：
    - 不再自動搜尋 Drive
    - 不再自動建立「Lemon Clean 系統設定」
    - 只使用 config.yaml / secrets / env 明確指定的主控表 ID

    新增、編輯、刪除地區仍然透過畫面完成；
    save_config() 會把結果寫回這張主控表。
    """
    specified_id = _get_config_sheet_id_from_local_or_secret(local_cfg)
    if specified_id:
        return specified_id

    raise RuntimeError(
        "找不到主控表 ID。請在 config.yaml 設定 master_sheet_id，"
        "或在 Streamlit secrets / 環境變數設定 CONFIG_SHEET_ID。"
    )

def _ensure_config_sheets(spreadsheet_id: str):
    """確保設定表內有「地區設定」與「排程設定」兩個工作表與表頭。"""
    svc = _build_sheets_service()
    meta = svc.spreadsheets().get(
        spreadsheetId=spreadsheet_id,
        fields="sheets.properties(sheetId,title)",
    ).execute()
    titles = [s["properties"]["title"] for s in meta.get("sheets", [])]

    requests = []
    if REGION_SHEET_NAME not in titles:
        requests.append({"addSheet": {"properties": {"title": REGION_SHEET_NAME}}})
    if SCHEDULE_SHEET_NAME not in titles:
        requests.append({"addSheet": {"properties": {"title": SCHEDULE_SHEET_NAME}}})
    if requests:
        svc.spreadsheets().batchUpdate(
            spreadsheetId=spreadsheet_id,
            body={"requests": requests},
        ).execute()

    def _ensure_header(sheet_name: str, headers: list[str], start_col: str = "A"):
        end_col = chr(ord(start_col) + len(headers) - 1)
        got = svc.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id,
            range=f"'{sheet_name}'!{start_col}1:{end_col}1",
        ).execute().get("values", [])
        first_row = got[0] if got else []
        if first_row[:len(headers)] != headers:
            svc.spreadsheets().values().update(
                spreadsheetId=spreadsheet_id,
                range=f"'{sheet_name}'!{start_col}1",
                valueInputOption="RAW",
                body={"values": [headers]},
            ).execute()

    _ensure_header(REGION_SHEET_NAME, REGION_HEADERS)
    # H/I 欄獨立於 A:F 之外確保表頭，避免動到中間的 G 欄（元大承攬費）。
    _ensure_header(REGION_SHEET_NAME, CONTRACT_REPORT_HEADERS, start_col="H")
    _ensure_header(REGION_SHEET_NAME, REVENUE_SUMMARY_HEADERS, start_col="J")
    _ensure_header(SCHEDULE_SHEET_NAME, SCHEDULE_HEADERS)


def _parse_schedule_value(key: str, value: str):
    text = str(value).strip()
    if key in ("enabled", "all_regions"):
        return text.lower() in ("true", "1", "yes", "y", "是", "啟用")
    if key == "days":
        return [int(x.strip()) for x in text.split(",") if x.strip()]
    return text


def _serialize_schedule_value(value):
    if isinstance(value, list):
        return ",".join(str(v) for v in value)
    if isinstance(value, bool):
        return "true" if value else "false"
    return "" if value is None else str(value)


def _read_config_from_sheet(spreadsheet_id: str) -> dict:
    """從 Google Sheet 讀取設定。"""
    svc = _build_sheets_service()
    _ensure_config_sheets(spreadsheet_id)

    # A:J 一次讀取以確保列對齊；G 欄（元大承攬費）不屬本程式管理，讀取後直接跳過。
    region_values = svc.spreadsheets().values().get(
        spreadsheetId=spreadsheet_id,
        range=f"'{REGION_SHEET_NAME}'!A2:J",
    ).execute().get("values", [])

    regions = []
    for row in region_values:
        row = row + [""] * (10 - len(row))
        name = str(row[0]).strip()
        if not name:
            continue
        regions.append({
            "name": name,
            "root_folder_id": str(row[1]).strip(),
            "allowance_id": str(row[2]).strip(),
            "salary_id": str(row[3]).strip(),
            "roster_id": str(row[4]).strip(),
            "mail_id": str(row[5]).strip(),
            "contract_report_id": str(row[7]).strip(),
            "contract_report_sheet": str(row[8]).strip(),
            "revenue_summary_id": str(row[9]).strip(),
        })

    schedule_values = svc.spreadsheets().values().get(
        spreadsheetId=spreadsheet_id,
        range=f"'{SCHEDULE_SHEET_NAME}'!A2:B",
    ).execute().get("values", [])

    schedule = {}
    for row in schedule_values:
        if not row:
            continue
        key = str(row[0]).strip()
        value = row[1] if len(row) > 1 else ""
        if key:
            try:
                schedule[key] = _parse_schedule_value(key, value)
            except Exception:
                schedule[key] = value

    if not schedule:
        schedule = {
            "enabled": False,
            "days": [10, 25],
            "time": "09:00",
            "timezone": "Asia/Taipei",
            "task": "建立期別資料夾與檔案",
            "all_regions": True,
        }

    return {
        "config_sheet_id": spreadsheet_id,
        "regions": regions,
        "schedule": schedule,
    }


def _write_config_to_sheet(spreadsheet_id: str, cfg: dict):
    """將地區與排程設定寫回 Google Sheet。"""
    svc = _build_sheets_service()
    _ensure_config_sheets(spreadsheet_id)

    # 頁面可能仍持有新增 J 欄前的快取資料。先讀取目前 Sheet 值；若某地區
    # dict 根本沒有 revenue_summary_id key，寫回時保留既有 ID，避免先清空
    # J 欄後把使用者剛填的設定洗掉。明確帶入空字串時仍視為使用者要清除。
    existing_rows = svc.spreadsheets().values().get(
        spreadsheetId=spreadsheet_id,
        range=f"'{REGION_SHEET_NAME}'!A2:J",
    ).execute().get("values", [])
    existing_revenue_ids = {
        str(row[0]).strip(): str(row[9]).strip()
        for row in existing_rows
        if row and str(row[0]).strip() and len(row) > 9
    }

    regions = cfg.get("regions", []) or []
    region_rows = [REGION_HEADERS]
    contract_report_rows = [CONTRACT_REPORT_HEADERS]
    revenue_summary_rows = [REVENUE_SUMMARY_HEADERS]
    for r in regions:
        region_rows.append([
            r.get("name", ""),
            r.get("root_folder_id", ""),
            r.get("allowance_id", ""),
            r.get("salary_id", ""),
            r.get("roster_id", ""),
            r.get("mail_id", ""),
        ])
        contract_report_rows.append([
            r.get("contract_report_id", ""),
            r.get("contract_report_sheet", ""),
        ])
        revenue_summary_rows.append([
            r.get(
                "revenue_summary_id",
                existing_revenue_ids.get(str(r.get("name", "")).strip(), ""),
            )
        ])

    schedule = cfg.get("schedule", {}) or {}
    schedule_rows = [SCHEDULE_HEADERS]
    for key in ["enabled", "days", "time", "timezone", "task", "all_regions"]:
        if key in schedule:
            schedule_rows.append([key, _serialize_schedule_value(schedule.get(key))])
    for key, value in schedule.items():
        if key not in ["enabled", "days", "time", "timezone", "task", "all_regions"]:
            schedule_rows.append([key, _serialize_schedule_value(value)])

    svc.spreadsheets().values().clear(
        spreadsheetId=spreadsheet_id,
        range=f"'{REGION_SHEET_NAME}'!A:F",
        body={},
    ).execute()
    svc.spreadsheets().values().update(
        spreadsheetId=spreadsheet_id,
        range=f"'{REGION_SHEET_NAME}'!A1",
        valueInputOption="RAW",
        body={"values": region_rows},
    ).execute()

    # H:I 獨立清空／寫回，不動 G 欄（元大承攬費）。
    svc.spreadsheets().values().clear(
        spreadsheetId=spreadsheet_id,
        range=f"'{REGION_SHEET_NAME}'!H:I",
        body={},
    ).execute()
    svc.spreadsheets().values().update(
        spreadsheetId=spreadsheet_id,
        range=f"'{REGION_SHEET_NAME}'!H1",
        valueInputOption="RAW",
        body={"values": contract_report_rows},
    ).execute()

    # J 欄獨立清空／寫回，不動 G 欄及 H:I 既有設定。
    svc.spreadsheets().values().clear(
        spreadsheetId=spreadsheet_id,
        range=f"'{REGION_SHEET_NAME}'!J:J",
        body={},
    ).execute()
    svc.spreadsheets().values().update(
        spreadsheetId=spreadsheet_id,
        range=f"'{REGION_SHEET_NAME}'!J1",
        valueInputOption="RAW",
        body={"values": revenue_summary_rows},
    ).execute()

    svc.spreadsheets().values().clear(
        spreadsheetId=spreadsheet_id,
        range=f"'{SCHEDULE_SHEET_NAME}'!A:B",
        body={},
    ).execute()
    svc.spreadsheets().values().update(
        spreadsheetId=spreadsheet_id,
        range=f"'{SCHEDULE_SHEET_NAME}'!A1",
        valueInputOption="RAW",
        body={"values": schedule_rows},
    ).execute()


@st.cache_data(ttl=60, show_spinner=False)
def load_config():
    """
    載入設定：Google Sheet 優先。
    若 Google Sheet 是空的且本機 config.yaml 有舊設定，會自動匯入一次。
    """
    local_cfg = _load_yaml_backup()
    try:
        sheet_id = _find_or_create_config_spreadsheet(local_cfg)
        sheet_cfg = _read_config_from_sheet(sheet_id)

        # 首次導入：永久設定表尚無地區，但本機 config.yaml 有地區時，自動搬到 Google Sheet。
        if not sheet_cfg.get("regions") and local_cfg.get("regions"):
            local_cfg["config_sheet_id"] = sheet_id
            _write_config_to_sheet(sheet_id, local_cfg)
            sheet_cfg = _read_config_from_sheet(sheet_id)

        sheet_cfg.setdefault("regions", [])
        sheet_cfg.setdefault("schedule", {})
        _save_yaml_backup(sheet_cfg)
        return sheet_cfg
    except Exception as e:
        if "429" in str(e) or "RATE_LIMIT_EXCEEDED" in str(e):
            st.warning("⚠️ Google Sheet 讀取暫達每分鐘上限，已使用本機設定；稍後自動重試。")
        else:
            st.warning(f"⚠️ 永久設定表讀取失敗，暫用 config.yaml：{e}")
        local_cfg.setdefault("regions", [])
        local_cfg.setdefault("schedule", {})
        return local_cfg


def save_config(cfg):
    """儲存設定：優先寫入 Google Sheet，再留一份 config.yaml 備援。"""
    try:
        sheet_id = cfg.get("config_sheet_id") or _find_or_create_config_spreadsheet(cfg)
        cfg["config_sheet_id"] = sheet_id
        _write_config_to_sheet(sheet_id, cfg)
    except Exception as e:
        st.warning(f"⚠️ 永久設定表寫入失敗，僅寫入 config.yaml：{e}")
    _save_yaml_backup(cfg)
    st.cache_data.clear()


config  = load_config()
regions = config.get("regions", [])


# ═══════════════════════════════════════════════════════════
# █ 區塊2：Session State 初始化
# ═══════════════════════════════════════════════════════════
if "logs" not in st.session_state:
    st.session_state.logs = ["[--:--:--] 系統已就緒，請選擇作業..."]
if "editing_region" not in st.session_state:
    st.session_state.editing_region = None
if "adding_region" not in st.session_state:
    st.session_state.adding_region = False
if "pending_run" not in st.session_state:
    st.session_state.pending_run = False
if "run_params" not in st.session_state:
    st.session_state.run_params = {}


# ═══════════════════════════════════════════════════════════
# █ 區塊3：日誌工具
# ═══════════════════════════════════════════════════════════
def add_log(message: str, level: str = "info"):
    import pytz
    now = datetime.now(pytz.timezone("Asia/Taipei")).strftime("%H:%M:%S")
    icons = {"info": "🔵", "success": "✅", "error": "❌", "warning": "⚠️"}
    icon  = icons.get(level, "🔵")
    st.session_state.logs.append(f"[{now}] {icon} {message}")
    if len(st.session_state.logs) > 500:
        st.session_state.logs = st.session_state.logs[-500:]
    if "log_placeholder" in st.session_state:
        _render_log(st.session_state.log_placeholder)


import re as _re
_LOG_URL_RE = _re.compile(r"https://docs\.google\.com/spreadsheets/[^\s<>\"]+")


def _render_log(placeholder):
    entries = list(st.session_state.logs)
    html = (
        '<div class="log-box">'
        '<div class="log-header">'
        '<span>📋 執行日誌</span>'
        '<span style="background:#1e4757;padding:3px 10px;border-radius:20px;font-size:0.75rem;">即時更新</span>'
        '</div><div class="log-scroll">'
    )
    for entry in reversed(entries):
        css = "log-entry"
        if "✅" in entry:
            css += " success"
        elif "❌" in entry:
            css += " error"
        elif "⚠️" in entry:
            css += " warning"
        entry = _LOG_URL_RE.sub(
            lambda m: f'<a href="{m.group(0)}" target="_blank" style="color:#7fd3ff;">開啟連結</a>',
            str(entry),
        )
        html += f'<div class="{css}">{entry}</div>'
    html += '</div></div>'
    placeholder.markdown(html, unsafe_allow_html=True)


def _store_pdf_result(result):
    """累加 PDF 下載清單：多地區／多項功能連續執行時不互相覆蓋（每次按▶執行時清空）。"""
    if not isinstance(result, dict) or not (result.get("pdfs") or result.get("failed")):
        return
    merged = st.session_state.get("pdf_result") or {"pdfs": {}, "failed": []}
    merged = {"pdfs": dict(merged.get("pdfs", {})), "failed": list(merged.get("failed", []))}
    merged["pdfs"].update(result.get("pdfs") or {})
    merged["failed"].extend(result.get("failed") or [])
    st.session_state["pdf_result"] = merged


# ═══════════════════════════════════════════════════════════
# █ 區塊4：執行功能選單設定
# ═══════════════════════════════════════════════════════════
FUNCTION_MAP = {
    "💰 金流對帳": [
        "① 建立期別資料夾與檔案（手動）",
        "② 期別訂單轉檔（xls/xlsx → Google Sheet）",
        "③ 期別訂單搬運",
        "④ 期別訂單加工",
        "⑤ 期別訂單分類",
        "⑥ 金流對帳轉檔（zip/csv/xlsx → Google Sheet）",
        "⑦ 搬運退款＋預收",
        "⑧ 搬運發票＋藍新",
        "⑨ 搬運ATM",
        "⑩ 金流對帳彙總＋檢核",
        "⑪ 立帳標記",
        "⑫ 搬入營收總表",
    ],
    "🧹 清潔承攬": [
        "① 前置作業",
        "② 00調薪",
        "③ 01專員請款",
        "④ 02儲值獎金",
        "⑤ 03新人實境",
        "⑥ 04新人實習",
        "⑦ 05組長津貼",
        "⑧ 06季獎金",
        "⑨ 結算作業",
        "⑩ 一鍵執行",
        "⑪ 產生PDF",
        "⑫ 產生專案PDF",
        "⑬ 場次時數",
        "⑭ 工具包押金",
    ],
    "📦 其他承攬": [
        "① 執行前置作業",
        "② 執行全部結算",
        "③ 產出全部PDF",
    ],
    "📨 承攬作業": [
        "① 承攬費通知信前置作業",
        "② 寄出承攬費通知信",
        "③ 工具包押金前置作業",
        "④ 寄出工具包押金通知信",
        "⑤ 更新寄信狀態",
        "⑥ 元大承攬費及工具包押金",
        "⑦ 清潔承攬／其他承攬費申報",
    ],
}


# ═══════════════════════════════════════════════════════════
# █ 區塊5：UI — 主標題
# ═══════════════════════════════════════════════════════════
st.markdown('<div class="app-title">🍋 Lemon Clean 薪資系統</div>', unsafe_allow_html=True)


# 大掃除日期：每年 11、12 月尚未設定本年度日期時提醒（設定在下方「🧹 大掃除日期」）
@st.cache_data(ttl=600, show_spinner=False)
def _load_cleanup_dates():
    from modules import cleanup_dates
    from modules.master_sheet import MASTER_SHEET_ID
    return cleanup_dates.load(MASTER_SHEET_ID)


try:
    from modules import cleanup_dates as _cleanup_dates
    _cd_today = datetime.now(ZoneInfo("Asia/Taipei")).date()
    if _cleanup_dates.needs_reminder(_cd_today, _load_cleanup_dates()):
        st.warning("🧹 請設定今年的大掃除日期（頁面下方「🧹 大掃除日期」），"
                   "前置作業會自動寫入各區薪資表 B2006～B2008。")
except Exception:
    pass


# ═══════════════════════════════════════════════════════════
# █ 區塊6：UI — 執行設定卡片
# ═══════════════════════════════════════════════════════════
st.markdown('<div class="card"><div class="card-title">⚙️ 執行設定</div>', unsafe_allow_html=True)

c1, c2 = st.columns(2)
with c1:
    st.markdown('<div class="field-label">📆 執行期別</div>', unsafe_allow_html=True)
    period = st.text_input("期別", value=get_auto_period(), label_visibility="collapsed", key="period")
with c2:
    st.markdown('<div class="field-label">🗂️ 執行系統</div>', unsafe_allow_html=True)
    system = st.selectbox(
        "系統",
        ["💰 金流對帳", "🧹 清潔承攬", "📦 其他承攬", "📨 承攬作業"],
        label_visibility="collapsed", key="system"
    )

st.markdown('<div class="field-label">🎯 執行功能（可複選，依序執行）</div>', unsafe_allow_html=True)
selected_functions = []
_deadline_shown = False
for function_name in FUNCTION_MAP[system]:
    if st.checkbox(function_name, key=f"func_{system}_{function_name}"):
        selected_functions.append(function_name)
        if system == "📨 承攬作業" and function_name in ("① 承攬費通知信前置作業", "② 寄出承攬費通知信") \
                and not _deadline_shown:
            _deadline_shown = True
            _tomorrow = (datetime.now(ZoneInfo("Asia/Taipei")) + timedelta(days=1)).date()
            _dc1, _dc2 = st.columns(2)
            with _dc1:
                st.date_input("回覆期限日期", value=_tomorrow, key="fee_reply_date")
            with _dc2:
                st.time_input("回覆期限時間", value=dt_time(14, 0), key="fee_reply_time", step=1800)
        if system == "📨 承攬作業" and function_name == "① 承攬費通知信前置作業":
            st.caption("執行後會產生本期範本草稿內文與群組公告文字，供複製貼上。")
        if system == "📨 承攬作業" and function_name == "② 寄出承攬費通知信":
            st.caption("用各區寄件 Gmail 寄出本期工作表中 F 欄（發送時間）空白的列；已寄過的不會重寄。"
                       "信件內文同「① 範本草稿內文」，回覆期限取上方設定。")
        if system == "📨 承攬作業" and function_name == "③ 工具包押金前置作業":
            st.caption("讀清潔承攬「場次時數薪資總表」第 121 列起的押金名單，建立／重整「期別工具包押金」工作表；"
                       "已寄出的狀態會保留。請先完成清潔承攬「⑭ 工具包押金」。")
        if system == "📨 承攬作業" and function_name == "④ 寄出工具包押金通知信":
            st.caption("寄出「期別工具包押金」工作表中 G 欄（發送時間）空白的列，內容同「<<MEMO>>」押金草稿；名單由「③ 工具包押金前置作業」建立。")
if system == "📨 承攬作業" and any(f in selected_functions
                                   for f in ("② 寄出承攬費通知信", "④ 寄出工具包押金通知信")):
    st.caption("寄出前會逐列核對：主旨、D 欄檔名、連結的實際檔名都要是 B 欄同一人，有任何一列不符就整批不寄。")
    st.text_input("測試收件信箱（填了只寄第一封測試信到這裡，不寄給專員）", key="fee_send_test_to")
    st.text_input("承攬費信件主旨註記（選填，加在主旨最前面，例如：【重寄】）", key="fee_subject_prefix")
    st.checkbox("✅ 我已確認名單與內容，要正式寄出", key="fee_send_confirm")

# ── 執行佇列：每項為 {area, system, function, engine}，可跨地區、跨系統 ──
active_queue = [
    item for item in st.session_state.get("execution_queue", [])
    if isinstance(item, dict)
]
current_item = active_queue[0] if active_queue else {}
selected_function = current_item.get("function", "") or (
    selected_functions[0] if len(selected_functions) == 1 else ""
)

ENGINE_KEYS = {
    "💰 金流對帳": "engine_payment",
    "🧹 清潔承攬": "engine_cleaning",
    "📦 其他承攬": "engine_other",
    "📨 承攬作業": "engine_contract_ops",
}
engine_key = ENGINE_KEYS[system]
saved_engine = str(config.get("schedule", {}).get(engine_key, "PYTHON")).upper()

# ── 執行地區（可複選） ──
st.markdown('<div class="field-label">🗺️ 執行地區（可複選，依地區依序執行）</div>', unsafe_allow_html=True)
region_names = [r["name"] for r in regions]
selected_names: list[str] = []
if region_names:
    # 標籤式複選（同 Tools App【整合執行】清潔異動已備妥）；預設第一個地區
    _picked_regions = [n for n in st.session_state.get("region_multi_pick", [region_names[0]])
                       if n in region_names]
    st.session_state["region_multi_pick"] = _picked_regions
    _picked_regions = st.multiselect(
        "地區", region_names, key="region_multi_pick",
        label_visibility="collapsed", placeholder="請選擇地區",
    )
    selected_names = [n for n in region_names if n in _picked_regions]
else:
    st.caption("尚未設定任何地區")

# 單一地區時沿用原本的變數（GAS 面板、元大放行檢查用）
selected_name = selected_names[0] if len(selected_names) == 1 else None
selected_region = next((r for r in regions if r["name"] == selected_name), {}) if selected_name else {}

requires_python = (len(selected_functions) > 1 or len(selected_names) > 1
                   or "⑩ 一鍵執行" in selected_functions)
engine_options = ["PYTHON"] if requires_python else ["PYTHON", "GAS"]
# 網頁上按下的按鈕都記一筆到主控表「salary-system執行Log-年度」；各功能執行結果另記
from modules import unified_log as _unified_log

_unified_log.install_button_hook(
    st, system=system, function="執行功能", period=period,
    message="、".join(selected_functions),
    operator=str(st.session_state.get("username", "") or ""),
    area="、".join(selected_names),
)

execution_engine = st.selectbox(
    "執行引擎",
    engine_options,
    index=1 if saved_engine == "GAS" and len(engine_options) > 1 else 0,
    help="尚未完成 Python 驗證的功能可切回 GAS；複選功能或地區時僅能使用 PYTHON。",
)

_IMPORT_FUNCS = ("② 00調薪", "③ 01專員請款", "④ 02儲值獎金", "⑤ 03新人實境",
                 "⑥ 04新人實習", "⑦ 05組長津貼", "⑩ 一鍵執行")
if (system == "🧹 清潔承攬" and execution_engine == "PYTHON"
        and any(f in selected_functions for f in _IMPORT_FUNCS)):
    _import_label = st.radio(
        "📥 00～05 匯入方式",
        ["IMPORTRANGE", "試跑比對", "PYTHON"],
        index=0, horizontal=True, key="import_method",
        help="IMPORTRANGE：原本做法（預設）。"
             "試跑比對：照原本 IMPORTRANGE 寫入（結果以它為準），另用 Python 算一次逐格比對，"
             "告訴你能不能切換 PYTHON。"
             "PYTHON：直接用 Python 寫入。"
             "試跑比對與 PYTHON 的結果都記到 LemonSalarySystem「Python匯入-期別」分頁，並在日誌顯示連結。",
    )
    _import_choice = {"試跑比對": "COMPARE"}.get(_import_label, _import_label)
else:
    _import_choice = "IMPORTRANGE"

start_clicked = st.button(
    "▶ 執行"
    + (f"（{len(selected_names)} 區 × {len(selected_functions)} 項）"
       if len(selected_names) > 1 and selected_functions else ""),
    use_container_width=True,
    disabled=(
        not selected_functions
        or not selected_names
        or bool(active_queue)
    ),
)

if start_clicked:
    from modules import period_inventory as _pinv
    _selected = [(a, system, f) for a in selected_names for f in selected_functions]
    _one_click_areas = {a for a, sy, f in _selected if sy == _pinv.CLEANING and f == _pinv.ONE_CLICK}
    if _one_click_areas:
        try:
            _oc_rows = _pinv.load_log_rows(period, datetime.now(ZoneInfo("Asia/Taipei")).year)
            _oc_punches = _pinv.load_punch_times(period, sorted(_one_click_areas))
            _oc_status = _pinv.build_inventory(
                _oc_rows, period, sorted(_one_click_areas), FUNCTION_MAP, _oc_punches)
        except Exception as e:
            _oc_status = None
            add_log(f"一鍵執行：讀取本期完成狀態失敗，為避免重複匯入已取消：{e}", "error")
        if _oc_status is None:
            _selected = [x for x in _selected if x[0] not in _one_click_areas or x[2] != _pinv.ONE_CLICK]
        else:
            _selected, _oc_skipped = _pinv.expand_one_click(_selected, _oc_status)
            for _a in sorted(_one_click_areas):
                _todo = [f for a, sy, f in _selected if a == _a and f in _pinv.ONE_CLICK_STEPS]
                _skip = _oc_skipped.get(_a, [])
                if _skip:
                    add_log(f"【{_a}】一鍵執行：本期已完成，略過 {'、'.join(_skip)}")
                if _todo:
                    add_log(f"【{_a}】一鍵執行：依序執行 {'、'.join(_todo)}")
                else:
                    add_log(f"✅【{_a}】一鍵執行：本期步驟都已完成，不需執行", "success")
    active_queue = _pinv.build_queue(
        _selected, region_names, {system: FUNCTION_MAP[system]}, engine=execution_engine, period=period,
    )
    for _item in active_queue:
        if _item["area"] in _one_click_areas and _item["function"] in _pinv.ONE_CLICK_STEPS:
            _item["one_click"] = True
    st.session_state["execution_queue"] = active_queue
    st.session_state.pop("pdf_result", None)
    st.session_state["import_method_run"] = _import_choice
    current_item = active_queue[0] if active_queue else {}
    selected_function = current_item.get("function", "")
    if len(active_queue) > 1:
        add_log(f"已排入 {len(active_queue)} 項：{'、'.join(selected_names)} × {'、'.join(selected_functions)}")

if active_queue and st.button("⏹ 取消後續佇列", use_container_width=True):
    st.session_state.pop("execution_queue", None)
    add_log(f"已取消佇列（{len(active_queue)} 項未執行）", "warning")
    st.rerun()

run_clicked = bool(active_queue)

st.markdown('</div>', unsafe_allow_html=True)

if st.session_state.get("gas_launch_url"):
    st.link_button(
        "🚀 開啟中央 GAS 面板",
        st.session_state["gas_launch_url"],
        use_container_width=True,
    )

if run_clicked:
    st.info(
        f"⏳ 準備執行：【{current_item.get('area', '')}】{current_item.get('system', '')} {selected_function}"
        + (f"（尚有 {len(active_queue)} 項）" if len(active_queue) > 1 else "")
    )


# ═══════════════════════════════════════════════════════════
# █ 區塊6-B：UI — 期別作業盤點（多地區 × 四大系統）
# ═══════════════════════════════════════════════════════════
st.markdown('<div class="card"><div class="card-title">📋 期別作業盤點</div>', unsafe_allow_html=True)
from modules import period_inventory as _inv

st.caption(
    "依期別列出金流對帳／清潔承攬／其他承攬／承攬作業每個功能在各地區的狀態"
    "（Python 執行紀錄＋主控表打卡，GAS 跑過的也算）："
    "✅ 完成　❌ 沒完成／失敗　— 不批次執行。全部勾選的地區都完成會在「完成」欄打 ✅。"
    "沒完成的功能預設打勾，按「執行」只補做沒完成的地區（依地區 → 系統 → 功能順序，某地區失敗只停該地區）。"
)
_inv_areas = st.multiselect(
    "盤點／執行地區", region_names,
    default=[a for a in (st.session_state.get("inventory_areas") or region_names) if a in region_names],
    key="inventory_area_pick",
)
if st.button("🔍 盤點", key="inventory_load", disabled=not _inv_areas or not period):
    try:
        with st.spinner("讀取主控表執行 Log 中…"):
            _rows = _inv.load_log_rows(period, datetime.now(ZoneInfo("Asia/Taipei")).year)
            _punches = _inv.load_punch_times(period, list(_inv_areas))
            try:
                from modules.service_fee_sender import load_send_progress
                _send_progress = load_send_progress(
                    period, list(_inv_areas),
                    {r["name"]: str(r.get("mail_id", "") or "") for r in regions},
                )
            except Exception as _exc:
                st.warning(f"讀取承攬服務費 mail 寄出進度失敗：{_exc}")
                _send_progress = {}
        st.session_state["inventory"] = {
            "period": period,
            "areas": list(_inv_areas),
            "status": _inv.build_inventory(_rows, period, list(_inv_areas), FUNCTION_MAP, _punches,
                                           _send_progress),
        }
        st.session_state["inventory_areas"] = list(_inv_areas)
        st.session_state.pop("inventory_select_all", None)
        st.session_state["inventory_select_version"] = st.session_state.get("inventory_select_version", 0) + 1
    except Exception as exc:
        st.error(f"盤點失敗：{exc}")

_inventory = st.session_state.get("inventory")
if _inventory and _inventory.get("period") != period:
    st.info(f"目前盤點結果是期別 {_inventory.get('period')}，請按「🔍 盤點」更新為 {period}。")
elif _inventory:
    import pandas as pd

    _inv_status = _inventory["status"]
    _areas = _inventory["areas"]
    _inv_rows = []
    for _sys, _funcs in _inv.inventory_map(FUNCTION_MAP).items():
        for _f in _funcs:
            _cells = {_a: _inv_status[(_a, _sys, _f)] for _a in _areas}
            _todo = [_a for _a in _areas if _cells[_a].state != _inv.DONE]
            _runnable = bool(_todo) and _f not in _inv.NOT_BATCHABLE
            if _f in _inv.NOT_BATCHABLE:
                _note = f"{_inv.NOT_BATCHABLE[_f]}，請在上方單獨執行"
            elif _todo:
                _note = "補做：" + "、".join(_todo)
            else:
                _note = ""
            _inv_rows.append({"system": _sys, "func": _f, "cells": _cells, "todo": _todo,
                              "done": not _todo, "runnable": _runnable, "note": _note})

    _inv_todo = [r for r in _inv_rows if not r["done"]]
    if not _inv_todo:
        st.success(f"✅ 期別 {period} 勾選地區的作業全部完成")
    else:
        st.warning(f"期別 {period}：{len(_inv_rows)} 個功能，✅ 完成 {len(_inv_rows) - len(_inv_todo)} 個、"
                   f"還有 **{len(_inv_todo)}** 個沒完成（可補做的已預設打勾）。")

    _col_all, _col_none, _ = st.columns([1, 1, 4])
    if _col_all.button("☑️ 全選", key="inventory_select_all_btn"):
        st.session_state["inventory_select_all"] = True
        st.session_state["inventory_select_version"] = st.session_state.get("inventory_select_version", 0) + 1
    if _col_none.button("⬜ 全不選", key="inventory_select_none_btn"):
        st.session_state["inventory_select_all"] = False
        st.session_state["inventory_select_version"] = st.session_state.get("inventory_select_version", 0) + 1
    _override = st.session_state.get("inventory_select_all")

    def _icon(stt):
        return "✅" if stt.state == _inv.DONE else "❌"

    _table = pd.DataFrame([{
        # 寄信類預設不勾，避免補做其他功能時順便寄出
        "執行": bool(r["runnable"] and (
            (r["func"] not in _inv.CONFIRM_FUNCS) if _override is None else _override)),
        "系統": r["system"],
        "功能": r["func"],
        "完成": "✅ 完成" if r["done"] else "❌ 未完成",
        **{_a: ("—" if r["func"] in _inv.NOT_BATCHABLE and r["cells"][_a].state != _inv.DONE
                else _icon(r["cells"][_a])) for _a in _areas},
        "說明": r["note"],
    } for r in _inv_rows])
    _edited = st.data_editor(
        _table, hide_index=True, use_container_width=True,
        key=f"inventory_editor_{st.session_state.get('inventory_select_version', 0)}",
        disabled=[c for c in _table.columns if c != "執行"],
    )

    with st.expander("各地區明細（執行時間、錯誤訊息）"):
        def _detail(stt):
            if stt.state == _inv.NONE:
                return f"未執行 {stt.message}".strip()
            text = f"{_icon(stt)} {stt.time}"
            return f"{text} {stt.message}".strip()

        st.dataframe(pd.DataFrame([{
            "系統": r["system"], "功能": r["func"],
            **{_a: _detail(r["cells"][_a]) for _a in _areas},
        } for r in _inv_rows]), hide_index=True, use_container_width=True)

    _flags = list(_edited["執行"])
    _selected_rows = [r for r, flag in zip(_inv_rows, _flags) if flag and r["runnable"]]
    for r in (r for r, flag in zip(_inv_rows, _flags) if flag and not r["runnable"]):
        st.caption(f"「{r['system']} {r['func']}」{'已完成' if r['done'] else '不能批次執行'}，不會執行。")
    _picked = [(_a, r["system"], r["func"]) for r in _selected_rows for _a in r["todo"]]
    if any(r["func"] in ("① 承攬費通知信前置作業", "② 寄出承攬費通知信") for r in _selected_rows):
        st.caption("承攬費通知信的回覆期限沿用上方設定（未設定則為明天 14:00）。")
    _needs_confirm = [r["func"] for r in _selected_rows if r["func"] in _inv.CONFIRM_FUNCS]
    _inv_confirmed = True
    if _needs_confirm:
        st.caption("寄信會先逐列核對主旨、檔名、連結是同一人，不符就整批不寄；已寄過的不會重寄。")
        _inv_confirmed = st.checkbox(
            f"✅ 我已確認名單與內容，要正式寄出（{'、'.join(_needs_confirm)}）", key="inventory_send_confirm")

    if st.button(
        f"▶️ 執行勾選的 {len(_selected_rows)} 個功能（共 {len(_picked)} 項）",
        key="inventory_run",
        use_container_width=True,
        disabled=not _picked or bool(active_queue) or not _inv_confirmed,
    ):
        _queue = _inv.build_queue(_picked, _areas, _inv.inventory_map(FUNCTION_MAP), engine="PYTHON",
                                  period=period, confirmed=bool(_needs_confirm and _inv_confirmed))
        st.session_state["execution_queue"] = _queue
        st.session_state.pop("pdf_result", None)
        st.session_state.pop("inventory", None)  # 執行後需重新盤點
        add_log(
            f"盤點補做：共 {len(_queue)} 項，地區："
            + "、".join(dict.fromkeys(item["area"] for item in _queue))
        )
        st.rerun()

st.markdown('</div>', unsafe_allow_html=True)


# ═══════════════════════════════════════════════════════════
# █ 區塊7：UI — 日誌區塊
# ═══════════════════════════════════════════════════════════
log_placeholder = st.empty()
st.session_state.log_placeholder = log_placeholder
_render_log(log_placeholder)

col_clear, _ = st.columns([1, 3])
with col_clear:
    if st.button("🗑️ 清除日誌"):
        st.session_state.logs = ["[--:--:--] 日誌已清除"]
        _render_log(log_placeholder)

# ── 承攬服務費公告（多地區時每區一份） ─────────────────────
_fee_map = st.session_state.get("fee_announcements") or {}
if _fee_map:
    st.markdown('<div class="card"><div class="card-title">📢 承攬服務費草稿／公告</div>', unsafe_allow_html=True)
    for _fee_idx, (_fee_region, _fee) in enumerate(_fee_map.items()):
        if len(_fee_map) > 1:
            st.markdown(f"#### 🗺️ {_fee_region}")
        st.markdown(
            f"**① 範本草稿內文**（{_fee.get('region', '')}"
            f"{'：' + _fee['mailbox'] if _fee.get('mailbox') else ''}，主旨「&lt;&lt;memo&gt;&gt;」的草稿）",
            unsafe_allow_html=True,
        )
        st.caption("用滑鼠選取下方框內全部文字複製，貼到 Gmail 草稿可保留紅字與粗體。")
        st.markdown(
            '<div style="border:1px solid #ddd;border-radius:6px;padding:12px;background:#fff;color:#222">'
            + _fee.get("mail_html", "") + "</div>",
            unsafe_allow_html=True,
        )
        if _fee_idx == len(_fee_map) - 1:
            st.markdown("**② 群組公告**（右上角按鈕可一鍵複製）")
            st.code(_fee.get("announcement", ""), language=None)
    if st.button("🗑️ 清除公告"):
        st.session_state.pop("fee_announcements", None)
        st.rerun()
    st.markdown('</div>', unsafe_allow_html=True)

# ── PDF 下載區塊 ──────────────────────────────────────────────
if st.session_state.get("pdf_result"):
    pdf_result = st.session_state["pdf_result"]
    pdfs   = pdf_result.get("pdfs", {})
    failed = pdf_result.get("failed", [])

    if pdfs:
        st.markdown('<div class="card"><div class="card-title">📥 PDF 下載</div>', unsafe_allow_html=True)
        for filename, pdf_bytes in pdfs.items():
            st.download_button(
                label      = f"⬇️ {filename}",
                data       = pdf_bytes,
                file_name  = filename,
                mime       = "application/pdf",
                key        = f"dl_{filename}",
                use_container_width = True,
            )
        if failed:
            st.warning(f"⚠️ 以下人員產出失敗（可重新執行）：{', '.join(failed)}")
        if st.button("🗑️ 清除下載清單"):
            del st.session_state["pdf_result"]
            st.rerun()
        st.markdown('</div>', unsafe_allow_html=True)
    elif not failed:
        del st.session_state["pdf_result"]


# ═══════════════════════════════════════════════════════════
# █ 區塊8：執行邏輯 — 共用前置檢查
# ═══════════════════════════════════════════════════════════
_run_engine = str(current_item.get("engine", "PYTHON")).upper()
_run_system = current_item.get("system", system)
_run_period = current_item.get("period", period)
_run_area = current_item.get("area", "")
_run_region = next((r for r in regions if r["name"] == _run_area), {})
_run_engine_key = ENGINE_KEYS.get(_run_system, engine_key)


def _remember_engine(value: str):
    """記住各系統上次使用的引擎；沒變就不寫回設定表（避免佇列每步都寫 Google Sheet）。"""
    schedule_cfg = config.setdefault("schedule", {})
    if str(schedule_cfg.get(_run_engine_key, "")).upper() != value:
        schedule_cfg[_run_engine_key] = value
        save_config(config)


if run_clicked and _run_engine == "GAS":
    import os
    from urllib.parse import urlencode

    _remember_engine("GAS")
    system, period = _run_system, _run_period
    selected_name, selected_region = _run_area, _run_region

    gas_url = str(
        _safe_secret("GAS_SCHEDULER_WEB_APP_URL", "")
        or os.environ.get("GAS_SCHEDULER_WEB_APP_URL", "")
    ).strip()

    try:
        if not gas_url:
            raise RuntimeError("尚未設定 GAS_SCHEDULER_WEB_APP_URL")
        if not selected_name:
            raise RuntimeError("請先選擇地區")
        root_id = selected_region.get("root_folder_id", "")
        if not root_id:
            raise RuntimeError(f"【{selected_name}】尚未設定根目錄 ID")

        if system == "💰 金流對帳":
            from modules.cleaning_process_1 import find_payment_file
            target_id = find_payment_file(root_id, period, selected_name)
            app_name = "payment"
        elif system == "🧹 清潔承攬":
            from modules.cleaning_process_1 import find_cleaning_file
            target_id = find_cleaning_file(root_id, period, selected_name)
            app_name = "cleaning"
        elif system == "📦 其他承攬":
            from modules.other_contract_process import _find_other_file
            target_id = _find_other_file(root_id, period, selected_name)
            app_name = "other"
        elif system == "✉️ 承攬 mail":
            target_id = ""
            app_name = "mail"
        else:
            raise RuntimeError("不支援的 GAS 系統")

        query = urlencode({
            "app": app_name,
            "spreadsheetId": target_id,
            "region": selected_name,
            "period": period,
        })
        st.session_state["gas_launch_url"] = f"{gas_url}?{query}"
        add_log(f"已建立中央 GAS 連結：{selected_name} {period}", "success")
        _unified_log.write(system=system, function=selected_function or "、".join(selected_functions),
                           run_type="手動（GAS）", area=selected_name or "", period=period, status="成功",
                           message="已建立中央 GAS 連結",
                           operator=str(st.session_state.get("username", "") or ""))
        st.session_state.pop("execution_queue", None)
        st.rerun()
    except Exception as e:
        add_log(f"中央 GAS 開啟失敗：{e}", "error")
        _unified_log.write(system=system, function=selected_function or "、".join(selected_functions),
                           run_type="手動（GAS）", area=selected_name or "", period=period, status="失敗",
                           message=str(e), operator=str(st.session_state.get("username", "") or ""))
        st.session_state.pop("execution_queue", None)

if run_clicked and _run_engine == "PYTHON":
    _remember_engine("PYTHON")
    from modules import import_engine as _import_engine
    _import_engine.set_engine_override(st.session_state.get("import_method_run", "IMPORTRANGE"))
    _period = _run_period
    _system = _run_system
    _func   = selected_function
    _plain_func = _func.split(" ", 1)[-1]
    _name   = _run_area
    _region = _run_region
    _step_failed = False
    _step_error = ""

    if not _period:
        add_log("請先輸入期別", "error")
        _step_failed, _step_error = True, "請先輸入期別"
    elif not _name or not _region:
        add_log("請先選擇已設定的地區", "error")
        _step_failed, _step_error = True, "請先選擇已設定的地區"
    else:
        root_id = _region.get("root_folder_id", "")
        if not root_id:
            add_log(f"【{_name}】尚未設定根目錄 ID", "error")
            _step_failed, _step_error = True, f"【{_name}】尚未設定根目錄 ID"
        else:
            _is_first_half = is_first_half(_period)
            half = "上半月" if _is_first_half else "下半月"
            add_log(f"執行【{_name}】{half} {_system} {_func}，期別：{_period}")
            _render_log(log_placeholder)

            try:
                from modules.master_sheet import record_execution, record_batch

                # ───────────────────────────────────────────────
                # █ 區塊8-A：金流對帳執行邏輯
                # ───────────────────────────────────────────────
                if _system == "💰 金流對帳":

                    if "① 建立期別" in _func:
                        from modules.payment_reconciliation import create_period
                        is_scheduled  = "排程" in _func
                        result        = create_period(root_id, _period, _name, add_log)
                        copied        = result.get('copied', 0)
                        add_log(f"建立完成，共複製 {copied} 個檔案", "success")
                        file_ids      = result.get("fileIds", {})
                        folder_id_val = result.get("folderId", None)
                        prefix        = "排程" if is_scheduled else "手動"
                        record_batch(_name, _period, [
                            {"task_key": f"{prefix}期別資料夾",   "count": folder_id_val},
                            {"task_key": f"{prefix}期別金流對帳", "count": file_ids.get("金流對帳")},
                            {"task_key": f"{prefix}期別清潔承攬", "count": file_ids.get("清潔承攬")},
                            {"task_key": f"{prefix}期別其他承攬", "count": file_ids.get("其他承攬")},
                            {"task_key": f"{prefix}期別元大帳戶", "count": file_ids.get("元大帳戶")},
                        ])

                    elif "② 期別訂單轉檔" in _func:
                        from modules.payment_reconciliation import convert_order_file
                        result      = convert_order_file(root_id, _period, _name, add_log)
                        add_log("期別訂單轉檔完成", "success")
                        order_count = None
                        try:
                            from modules.auth import open_spreadsheet
                            file_id = result.get("fileId")
                            if file_id:
                                ss_order    = open_spreadsheet(file_id)
                                ws          = ss_order.worksheets()[0]
                                b_vals      = ws.col_values(2)
                                order_count = len([v for v in b_vals[1:] if v and v.strip()])
                                add_log(f"🔵 訂單筆數：{order_count} 筆")
                        except Exception as e:
                            add_log(f"⚠️ 讀取筆數失敗：{e}", "warning")
                        record_execution(_name, _period, "期別訂單轉檔", order_count)

                    elif "③ 期別訂單搬運" in _func:
                        from modules.payment_reconciliation import copy_orders_to_template
                        result    = copy_orders_to_template(root_id, _period, _name, add_log)
                        count     = result["count"]
                        start_row = result["start_row"]
                        add_log(f"搬運完成：{count} 筆，起始列：{start_row}", "success")
                        if result.get("finance_check_count"):
                            add_log(f"待調整訂單 {result['finance_check_count']} 筆已標綠底，"
                                    f"請確認待加收／待退款／發票欄位是否要調整", "warning")
                        key = f"start_row_{_period}_{_name}"
                        st.session_state[key] = start_row
                        record_batch(_name, _period, [
                            {"task_key": "訂單起始列",   "count": start_row},
                            {"task_key": "複製期別訂單", "count": count},
                        ])

                    elif "④ 期別訂單加工" in _func:
                        from modules.payment_reconciliation import process_template
                        key       = f"start_row_{_period}_{_name}"
                        start_row = st.session_state.get(key)
                        try:
                            from modules.master_sheet import get_recorded_value
                            recorded_start = get_recorded_value(_name, _period, "訂單起始列")
                            if recorded_start and start_row and int(recorded_start) != int(start_row):
                                add_log(f"⚠️ Double check 不一致：session={start_row}，打卡表={recorded_start}，使用打卡表的值", "warning")
                                start_row = int(recorded_start)
                            elif recorded_start and not start_row:
                                start_row = int(recorded_start)
                                add_log(f"🔵 從打卡表讀取起始列：{start_row}")
                        except Exception:
                            pass
                        result          = process_template(root_id, _period, _name, start_row, add_log)
                        sort_count      = result['sort_count']
                        mark_count      = result['mark_count']
                        expand_count    = result['expand_count']
                        category_counts = result.get('category_counts', {})
                        before_main     = result.get('before_main', {})
                        after_main      = result.get('after_main', {})
                        after_rows      = result.get('after_rows', {})
                        add_log(f"加工完成：排序 {sort_count} 筆，異常 {mark_count} 筆，拆解新增 {expand_count} 列", "success")
                        for w in result.get("warnings", []):
                            add_log(w, "warning")
                        st.session_state[f"category_counts_{_period}_{_name}"] = category_counts
                        st.session_state[f"after_rows_{_period}_{_name}"]      = after_rows
                        svc_list = ["清潔", "水洗", "家電", "收納", "座椅", "地毯"]
                        batch = [
                            {"task_key": "加工-排序",            "count": sort_count},
                            {"task_key": "加工-K欄標註異常標橘底", "count": mark_count},
                        ]
                        for svc in svc_list:
                            batch.append({"task_key": f"加工前-{svc}主單數", "count": before_main.get(svc, 0)})
                        for svc in svc_list:
                            batch.append({"task_key": f"加工後-{svc}主單數", "count": after_main.get(svc, 0)})
                        for svc in svc_list:
                            batch.append({"task_key": f"加工-{svc}加工列數", "count": after_rows.get(svc, 0)})
                        batch.append({"task_key": "加工-儲值金列數", "count": after_rows.get("儲值金", 0)})
                        record_batch(_name, _period, batch)

                    elif "⑤ 期別訂單分類" in _func:
                        from modules.payment_reconciliation import copy_classified_data
                        from modules.master_sheet import get_recorded_value
                        key             = f"start_row_{_period}_{_name}"
                        start_row       = st.session_state.get(key)
                        category_counts = st.session_state.get(f"category_counts_{_period}_{_name}", {})
                        try:
                            recorded_start = get_recorded_value(_name, _period, "訂單起始列")
                            recorded_count = get_recorded_value(_name, _period, "複製期別訂單")
                            if recorded_start:
                                recorded_start = int(recorded_start)
                            if recorded_count:
                                recorded_count = int(recorded_count)
                            if start_row and recorded_start and start_row != recorded_start:
                                add_log(f"⚠️ Double check：起始列不一致 session={start_row}，打卡表={recorded_start}，使用打卡表", "warning")
                                start_row = recorded_start
                            elif not start_row and recorded_start:
                                start_row = recorded_start
                                add_log(f"🔵 從打卡表讀取起始列：{start_row}")
                            if start_row and recorded_count:
                                add_log(f"🔵 Double check：起始列={start_row}，③筆數={recorded_count} ✅")
                        except Exception as e:
                            add_log(f"⚠️ Double check 失敗：{e}", "warning")
                        counts = copy_classified_data(root_id, _period, _name, start_row, category_counts, add_log)
                        add_log("分類搬運完成", "success")
                        for k, v in counts.items():
                            if v > 0:
                                add_log(f"　{k}：{v} 筆")
                        svc_task_map = {
                            "清潔": "複製清潔訂單列數",
                            "水洗": "複製水洗訂單列數",
                            "家電": "複製家電訂單列數",
                            "收納": "複製收納訂單列數",
                            "座椅": "複製座椅訂單列數",
                            "地毯": "複製地毯訂單列數",
                        }
                        batch = []
                        for label, task_key in svc_task_map.items():
                            batch.append({"task_key": task_key, "count": counts.get(label, 0)})
                        record_batch(_name, _period, batch)

                        # 本期沒有任何其他承攬訂單時，也要執行其他承攬前置作業：
                        # 上半月會清掉前期留下的訂單，避免殘留被當成本期計算
                        _other_labels = ("水洗", "家電", "收納", "座椅", "地毯")
                        if sum(int(counts.get(k, 0) or 0) for k in _other_labels) == 0:
                            add_log("本期沒有其他承攬訂單，自動執行其他承攬前置作業（清除前期殘留）")
                            from modules.other_contract_process import run_other_preprocess
                            run_other_preprocess(root_id, _name, _period, _period.endswith("-1"), None,
                                                 lambda m: add_log(m, "error" if "❌" in m else "info"))

                    elif "⑥ 金流對帳轉檔" in _func:
                        from modules.payment_reconciliation import convert_payment_file
                        from modules.auth import open_spreadsheet
                        result   = convert_payment_file(root_id, _period, _name, add_log)
                        file_ids = result.get("fileIds", {})
                        add_log("金流對帳轉檔完成", "success")

                        def _get_sheet_count(fid):
                            if not fid:
                                return None
                            try:
                                ss     = open_spreadsheet(fid)
                                ws     = ss.worksheets()[0]
                                b_vals = ws.col_values(2)
                                count  = len([v for v in b_vals[1:] if v and v.strip()])
                                if count == 0:
                                    a_vals = ws.col_values(1)
                                    count  = len([v for v in a_vals[1:] if v and v.strip()])
                                return count if count > 0 else None
                            except Exception:
                                return None

                        record_batch(_name, _period, [
                            {"task_key": "期別發票解壓縮",        "count": None},
                            {"task_key": "期別發票轉檔",          "count": _get_sheet_count(file_ids.get("發票"))},
                            {"task_key": "期別已退款全部加收轉檔", "count": _get_sheet_count(file_ids.get("已退款全部加收"))},
                            {"task_key": "期別已退款全部退款轉檔", "count": _get_sheet_count(file_ids.get("已退款全部退款"))},
                            {"task_key": "期別預收轉檔",           "count": _get_sheet_count(file_ids.get("預收"))},
                            {"task_key": "期別藍新收款轉檔",       "count": _get_sheet_count(file_ids.get("藍新收款"))},
                            {"task_key": "期別藍新退款轉檔",       "count": _get_sheet_count(file_ids.get("藍新退款"))},
                        ])

                    elif "⑦ 搬運退款" in _func:
                        from modules.payment_reconciliation import move_refund_and_prepaid
                        counts = move_refund_and_prepaid(root_id, _period, _name, add_log)
                        add_log("退款＋預收搬運完成", "success")
                        for k, v in counts.items():
                            add_log(f"　{k}：{v} 筆")
                        record_batch(_name, _period, [
                            {"task_key": "複製已退款全部加收", "count": counts.get("已退款全部加收")},
                            {"task_key": "複製已退款全部退款", "count": counts.get("已退款全部退款")},
                            {"task_key": "複製預收",           "count": counts.get("預收")},
                        ])

                    elif "⑧ 搬運發票" in _func:
                        from modules.payment_reconciliation import move_invoice_and_bluenew
                        counts = move_invoice_and_bluenew(root_id, _period, _name, add_log)
                        add_log("發票＋藍新搬運完成", "success")
                        for k, v in counts.items():
                            if v > 0:
                                add_log(f"　{k}：{v} 筆")
                        record_batch(_name, _period, [
                            {"task_key": "複製發票",     "count": counts.get("發票")},
                            {"task_key": "複製藍新收款", "count": counts.get("藍新收款")},
                            {"task_key": "複製藍新退款", "count": counts.get("藍新退款")},
                        ])

                    elif "⑨ 搬運ATM" in _func:
                        from modules.payment_reconciliation import move_atm_from_allowance
                        allowance_id = cfg_for_period(_region, _period).get("allowance_id", "")
                        result = move_atm_from_allowance(allowance_id, root_id, _period, _name, add_log)
                        add_log(f"搬運ATM完成：{result['count']} 筆", "success")

                    elif "⑩ 金流對帳彙總" in _func:
                        from modules.payment_reconciliation import (
                            copy_template_to_reconciliation,
                            check_reconciliation,
                            reverse_check_sources,
                            setup_reconciliation_marks,
                        )
                        # 先清空金流對帳 A2:BJ，再搬運範本、設 BK1 並下拉 BL:BQ。
                        result = copy_template_to_reconciliation(root_id, _period, _name, add_log)
                        add_log(f"範本彙總完成：{result['count']} 筆，起始列：{result['start_row']}", "success")

                        # 搬運完成後，才清空核對欄/底色、標記異常並設定篩選。
                        setup_reconciliation_marks(root_id, _period, _name, add_log)

                        # BR 發票核對為 #N/A → 查後台待退狀態，已全額退款就在 BK 標示。
                        try:
                            from modules.payment_reconciliation import mark_full_refund_for_invoice_na
                            refund_result = mark_full_refund_for_invoice_na(root_id, _period, _name, add_log)
                            if refund_result["marked"]:
                                add_log(f"BK 已標示已全額退款：{len(refund_result['marked'])} 張訂單", "success")
                        except Exception as refund_exc:
                            add_log(f"⚠️ 發票核對 #N/A 查詢待退狀態失敗：{refund_exc}", "warning")

                        check_result = check_reconciliation(root_id, _period, _name, add_log)
                        issues = check_result.get("issues", [])
                        if issues:
                            add_log(f"⚠️ 對帳檢核：本期 {check_result['checked']} 筆中，{len(issues)} 筆缺漏", "warning")

                            issue_summary: dict[tuple, int] = {}
                            for it in issues:
                                key = (it["sheet"], it["reason_type"])
                                issue_summary[key] = issue_summary.get(key, 0) + 1
                            st.markdown("**⑨ 對帳檢核缺漏彙總**")
                            st.dataframe(
                                [
                                    {"來源工作表": sheet, "原因": reason_type, "筆數": count}
                                    for (sheet, reason_type), count in sorted(
                                        issue_summary.items(), key=lambda kv: -kv[1]
                                    )
                                ],
                                use_container_width=True,
                            )
                            st.markdown("**⑨ 對帳檢核缺漏明細**")
                            st.dataframe(
                                [
                                    {
                                        "列號": it["row"], "訂單編號": it["order_no"],
                                        "來源工作表": it["sheet"], "金流對帳欄位": it["column"],
                                        "原因": it["reason_type"], "詳細說明": it["reason"],
                                    }
                                    for it in issues
                                ],
                                use_container_width=True,
                            )
                        else:
                            add_log(f"對帳檢核完成：本期 {check_result['checked']} 筆全部對上", "success")

                        reverse_result = reverse_check_sources(root_id, _period, _name, add_log)
                        total_missing = sum(len(v["missing"]) for v in reverse_result.values())
                        if total_missing:
                            add_log(f"⚠️ 反向比對：來源工作表共 {total_missing} 筆本期資料在「金流對帳」查無對應訂單", "warning")
                            st.markdown("**⑨ 反向比對缺漏明細**")
                            st.dataframe(
                                [
                                    {"來源工作表": name, "訂單編號": order_no}
                                    for name, v in reverse_result.items()
                                    for order_no in v["missing"]
                                ],
                                use_container_width=True,
                            )
                        else:
                            add_log("反向比對完成：來源工作表本期資料皆能在「金流對帳」找到", "success")

                        from modules.master_sheet import append_reconciliation_log, append_reconciliation_execution
                        log_entries = [
                            {
                                "檢查類型": "對帳檢核", "來源工作表": it["sheet"],
                                "列號": it["row"], "訂單編號": it["order_no"],
                                "金流對帳欄位": it["column"], "原因": it["reason"],
                            }
                            for it in issues
                        ] + [
                            {
                                "檢查類型": "反向比對", "來源工作表": name,
                                "列號": "", "訂單編號": order_no,
                                "金流對帳欄位": "",
                                "原因": f"{name} 本期訂單在「金流對帳」查無對應",
                            }
                            for name, v in reverse_result.items()
                            for order_no in v["missing"]
                        ]
                        if log_entries:
                            append_reconciliation_log(_name, _period, log_entries)
                            add_log(f"🔵 已寫入主控表「對帳檢核Log」：{len(log_entries)} 筆", "success")

                        append_reconciliation_execution(
                            _name, _period, result["count"], len(issues), total_missing,
                        )

                    elif "⑪ 立帳標記" in _func:
                        from modules.payment_reconciliation import mark_reconciliation_accounts
                        result = mark_reconciliation_accounts(
                            root_id, _period, _name, add_log
                        )
                        add_log(f"立帳標記完成：{result['count']} 筆", "success")
                        record_execution(
                            _name, _period, "立帳標記", result["count"]
                        )

                    elif "⑫ 搬入營收總表" in _func:
                        from modules.payment_reconciliation import export_reconciliation_to_revenue
                        revenue_summary_id = str(
                            _region.get("revenue_summary_id", "") or ""
                        ).strip()
                        if not revenue_summary_id:
                            # 避免 Streamlit 60 秒設定快取看不到剛在地區設定表
                            # 填入的 ID；只在目前值空白時直接讀取最新設定。
                            sheet_id = (
                                config.get("config_sheet_id")
                                or _find_or_create_config_spreadsheet(config)
                            )
                            fresh_config = _read_config_from_sheet(sheet_id)
                            fresh_region = next(
                                (
                                    r for r in fresh_config.get("regions", [])
                                    if r.get("name") == _name
                                ),
                                {},
                            )
                            revenue_summary_id = str(
                                fresh_region.get("revenue_summary_id", "") or ""
                            ).strip()
                        # 期別所屬年度的營業額總表（202701 → 2027 檔）
                        revenue_summary_id = cfg_for_period(
                            {"revenue_summary_id": revenue_summary_id}, _period
                        ).get("revenue_summary_id", revenue_summary_id)
                        result = export_reconciliation_to_revenue(
                            root_id, revenue_summary_id, _period, _name, add_log
                        )
                        add_log(
                            f"搬入營收總表完成：{result['sheet']}，{result['count']} 列",
                            "success",
                        )
                        record_execution(
                            _name, _period, "搬入營收總表", result["count"]
                        )

                # ───────────────────────────────────────────────
                # █ 區塊8-B：清潔承攬執行邏輯
                # ───────────────────────────────────────────────
                elif _system == "🧹 清潔承攬":
                    from modules.cleaning_process_1 import find_cleaning_file, find_payment_file

                    try:
                        cleaning_file_id = find_cleaning_file(root_id, _period, _name)
                        add_log(f"找到清潔承攬檔案：{cleaning_file_id}")
                    except FileNotFoundError as e:
                        add_log(str(e), "error")
                        cleaning_file_id = None

                    # 儲值獎金需要金流對帳 ID，提前取得（其他作業不需要）
                    _payment_file_id = None
                    if cleaning_file_id and _func == "④ 02儲值獎金":
                        try:
                            _payment_file_id = find_payment_file(root_id, _period, _name)
                            add_log(f"找到金流對帳檔案：{_payment_file_id}")
                        except FileNotFoundError as e:
                            add_log(str(e), "error")
                            cleaning_file_id = None  # 找不到就中止

                    if cleaning_file_id:

                        def _make_live_log():
                            """建立即時寫入 add_log 的 log list（每次 append 就立即顯示）。"""
                            class LiveLog(list):
                                def append(self, msg):
                                    super().append(msg)
                                    lvl = "success" if msg.startswith("✅") else \
                                          "error"   if msg.startswith("❌") else \
                                          "warning" if msg.startswith("⚠️") else "info"
                                    add_log(msg, lvl)
                            return LiveLog()

                        def _run(fn, **kwargs):
                            """執行清潔承攬函數，log 即時顯示在 Streamlit 日誌區。"""
                            live = _make_live_log()
                            success = fn(
                                cleaning_file_id=cleaning_file_id,
                                region=_name,
                                period=_period,
                                is_first_half=_is_first_half,
                                log=live,
                                region_cfg=cfg_for_period(_region, _period),
                                **kwargs,
                            )
                            return success

                        if _func == "① 前置作業":
                            from modules.cleaning_process_1 import run_preparation
                            success = _run(run_preparation)

                        elif _func == "② 00調薪":
                            from modules.cleaning_process_1 import run_adjustment
                            success = _run(run_adjustment)

                        elif _func == "③ 01專員請款":
                            from modules.cleaning_process_2 import run_allowance
                            success = _run(run_allowance)

                        elif _func == "④ 02儲值獎金":
                            from modules.cleaning_process_2 import run_voucher
                            success = _run(run_voucher, payment_file_id=_payment_file_id)

                        elif _func == "⑤ 03新人實境":
                            from modules.cleaning_process_2 import run_newcomer
                            success = _run(run_newcomer)

                        elif _func == "⑥ 04新人實習":
                            from modules.cleaning_process_2 import run_intern
                            success = _run(run_intern)

                        elif _func == "⑦ 05組長津貼":
                            from modules.cleaning_process_2 import run_leader
                            success = _run(run_leader)

                        elif _func == "⑧ 06季獎金":
                            from modules.cleaning_process_3 import run_season_bonus
                            success = _run(run_season_bonus)

                        elif _func == "⑨ 結算作業":
                            from modules.cleaning_process_3 import run_settlement
                            success = _run(run_settlement)

                        elif _func == "⑩ 一鍵執行":
                            # 按下執行時已展開成各步驟，不會單獨執行到這裡
                            add_log("一鍵執行需從「▶ 執行」啟動", "warning")
                            success = False

                        elif _func == "⑬ 場次時數":
                            from modules.cleaning_process_4 import run_session_hours
                            success = _run(run_session_hours)

                        elif _func == "⑮ 清潔承攬費申報":  # 已移到「📨 承攬作業 ⑥」
                            from modules.cleaning_process_4 import run_contract_report
                            success = _run(run_contract_report)

                        elif _func == "⑭ 工具包押金":
                            from modules.cleaning_process_4 import run_tool_deposit
                            success = _run(run_tool_deposit)

                        elif _func in ("⑪ 產生PDF", "⑫ 產生專案PDF"):
                            from modules.cleaning_pdf import run_pdf
                            root_id  = _region.get("root_folder_id", "")
                            job_type = "CLEANING" if _func == "⑪ 產生PDF" else "PROJECT"
                            live     = _make_live_log()
                            pdf_result = run_pdf(
                                cleaning_file_id = cleaning_file_id,
                                root_folder_id   = root_id,
                                region           = _name,
                                period           = _period,
                                job_type         = job_type,
                                log              = live,
                                region_cfg       = cfg_for_period(_region, _period),
                            )
                            # 儲存到 session_state 供 rerun 後顯示下載按鈕
                            if isinstance(pdf_result, dict):
                                _store_pdf_result(pdf_result)
                                success = int(pdf_result.get("success_count") or len(pdf_result.get("pdfs", {}))) > 0
                                if job_type == "PROJECT" and pdf_result.get("no_targets"):
                                    add_log(f"【{_name}】本期無專案人員，略過產生專案PDF", "info")
                                    success = True
                            else:
                                # 舊版 run_pdf 回傳 bool，GitHub 尚未更新
                                success = bool(pdf_result)
                                add_log("⚠️ cleaning_pdf.py 需更新至最新版（GitHub push）", "warning")

                        else:
                            add_log(f"{_func} 尚未實作", "warning")
                            success = False

                        if success is False:
                            raise RuntimeError(f"{_func} 執行失敗，已停止後續功能")
                    else:
                        raise RuntimeError("找不到執行所需的清潔承攬或金流對帳檔案")

                # ───────────────────────────────────────────────
                # █ 區塊8-C：其他承攬執行邏輯
                # ───────────────────────────────────────────────
                elif _system == "📦 其他承攬":
                    from modules.other_contract_process import (
                        run_other_preprocess,
                        run_other_settlement,
                        run_other_pdf,
                    )

                    def other_log(message):
                        level = "success" if "✅" in message else \
                                "error" if "❌" in message else \
                                "warning" if "⚠️" in message else "info"
                        add_log(message, level)

                    if _plain_func == "執行前置作業":
                        result = run_other_preprocess(
                            root_folder_id=root_id, region=_name, period=_period,
                            is_first_half=_is_first_half, service_type=None, log=other_log,
                        )
                        failed = [name for name, count in result.items() if count < 0]
                        if failed:
                            add_log(f"其他承攬前置部分失敗：{'、'.join(failed)}；請稍後重跑", "warning")
                        else:
                            add_log(f"其他承攬前置完成：{result}", "success")
                    elif _plain_func == "執行全部結算":
                        result = run_other_settlement(
                            root_folder_id=root_id, region=_name, period=_period,
                            service_type=None, log=other_log,
                        )
                        add_log("其他承攬結算完成", "success")
                    elif _plain_func == "產出全部PDF":
                        result = run_other_pdf(
                            root_folder_id=root_id, region=_name, period=_period,
                            service_type=None, log=other_log,
                        )
                        _store_pdf_result(result)
                        add_log(
                            f"其他承攬 PDF：成功 {result.get('success_count', 0)}，"
                            f"失敗 {len(result.get('failed', []))}",
                            "success" if not result.get("failed") else "warning",
                        )
                    else:
                        add_log(f"{_func} 尚未實作", "warning")

                elif _system == "📨 承攬作業":

                    if _plain_func == "承攬費通知信前置作業":
                        from modules.service_fee_mail import sync_service_fee_mail
                        
                        def contract_log(message):
                            level = (
                                "success" if "✅" in message else
                                "error" if "❌" in message else
                                "warning" if "⚠️" in message else
                                "info"
                            )
                            add_log(message, level)

                        count = sync_service_fee_mail(
                            root_folder_id=root_id,
                            period=_period,
                            region=_name,
                            mail_id=str(_region.get("mail_id", "") or ""),
                            roster_id=str(_region.get("roster_id", "") or ""),
                            log=contract_log,
                        )

                        add_log(f"承攬費通知信完成：{count} 筆", "success")

                        # 範本草稿內文＋公告（服務期間依期別自動帶入，回覆期限取畫面輸入）
                        from modules.service_fee_draft import (
                            build_announcement,
                            build_mail_html,
                            region_mailbox,
                        )
                        _reply_deadline = datetime.combine(
                            st.session_state.get("fee_reply_date")
                            or (datetime.now(ZoneInfo("Asia/Taipei")) + timedelta(days=1)).date(),
                            st.session_state.get("fee_reply_time") or dt_time(14, 0),
                        )
                        st.session_state.setdefault("fee_announcements", {})[_name] = {
                            "region": _name,
                            "mailbox": region_mailbox(_name),
                            "mail_html": build_mail_html(_period, _name, _reply_deadline),
                            "announcement": build_announcement(
                                _period, _reply_deadline,
                                datetime.now(ZoneInfo("Asia/Taipei")).date(),
                            ),
                        }
                        add_log("草稿內文與公告已產生，請至下方「📢 承攬服務費草稿／公告」複製", "success")

                    elif _plain_func == "工具包押金前置作業":
                        from modules.service_fee_mail import sync_tool_deposit

                        def deposit_log(message):
                            add_log(message, "success" if "✅" in message else "error" if "❌" in message
                                    else "warning" if "⚠️" in message else "info")

                        sync_tool_deposit(
                            root_folder_id=root_id,
                            period=_period,
                            region=_name,
                            mail_id=str(_region.get("mail_id", "") or ""),
                            log=deposit_log,
                        )

                    elif _plain_func in ("寄出承攬費通知信", "更新寄信狀態", "寄出工具包押金通知信"):
                        from modules import service_fee_sender as _sender

                        def sender_log(message):
                            add_log(message, "success" if "✅" in message else "error" if "❌" in message
                                    else "warning" if "⚠️" in message else "info")

                        _mail_id = str(_region.get("mail_id", "") or "")
                        _from_inventory = bool(current_item.get("confirmed"))
                        _test_to = "" if _from_inventory else \
                            str(st.session_state.get("fee_send_test_to", "") or "").strip()
                        if _plain_func != "更新寄信狀態" and not _test_to and not _from_inventory \
                                and not st.session_state.get("fee_send_confirm"):
                            raise RuntimeError("尚未勾選「我已確認名單與內容，要正式寄出」，未寄出任何信")
                        if _plain_func == "更新寄信狀態":
                            _sender.run_refresh(_name, _period, mail_id=_mail_id, log=sender_log)
                        elif _plain_func == "寄出工具包押金通知信":
                            _dep_result = _sender.run_send_deposit(_name, _period, mail_id=_mail_id,
                                                                   log=sender_log, test_to=_test_to)
                            if _dep_result["failed"]:
                                raise RuntimeError(f"{len(_dep_result['failed'])} 封寄送失敗，見工作表 H 欄")
                        else:
                            _send_deadline = datetime.combine(
                                st.session_state.get("fee_reply_date")
                                or (datetime.now(ZoneInfo("Asia/Taipei")) + timedelta(days=1)).date(),
                                st.session_state.get("fee_reply_time") or dt_time(14, 0),
                            )
                            # 點連結追蹤改用獨立設定 MAIL_TRACK_WEB_APP_URL；未設定就不追蹤，
                            # 信中直接放承攬服務費連結（與測試信相同）。不再沿用排程／PDF 的 GAS 網址。
                            _gas_track_url = str(
                                _safe_secret("MAIL_TRACK_WEB_APP_URL", "")
                                or os.environ.get("MAIL_TRACK_WEB_APP_URL", "")
                            ).strip()
                            _send_result = _sender.run_send(_name, _period, _send_deadline, mail_id=_mail_id,
                                                            log=sender_log, test_to=_test_to,
                                                            gas_url=_gas_track_url,
                                                            subject_prefix=str(st.session_state.get(
                                                                "fee_subject_prefix", "") or "").strip())
                            if _send_result["failed"]:
                                raise RuntimeError(f"{len(_send_result['failed'])} 封寄送失敗，見工作表 G 欄")

                    elif _plain_func == "元大承攬費及工具包押金":
                        from modules.cleaning_process_1 import find_cleaning_file
                        from modules.cleaning_process_4 import (
                            run_yuanta_deposit,
                            run_yuanta_fee,
                        )

                        cleaning_file_id = find_cleaning_file(root_id, _period, _name)

                        class LiveLog(list):
                            def append(self, msg):
                                super().append(msg)
                                level = (
                                    "success" if msg.startswith("✅") else
                                    "error" if msg.startswith("❌") else
                                    "warning" if msg.startswith("⚠️") else
                                    "info"
                                )
                                add_log(msg, level)

                        _y_kwargs = dict(
                            cleaning_file_id=cleaning_file_id, region=_name, period=_period,
                            is_first_half=_is_first_half, region_cfg=cfg_for_period(_region, _period),
                        )
                        if not run_yuanta_fee(log=LiveLog(), **_y_kwargs):
                            raise RuntimeError("元大承攬費執行失敗")
                        if not _period.endswith("-2"):
                            add_log("元大工具包押金只做下半月（-2），本期略過", "info")
                        elif not run_yuanta_deposit(log=LiveLog(), **_y_kwargs):
                            raise RuntimeError("元大工具包押金執行失敗")

                    elif _plain_func == "清潔承攬／其他承攬費申報":
                        from modules.contract_report import run_contract_report_all

                        def report_log(message):
                            add_log(message, "success" if "✅" in message else "error" if "❌" in message
                                    else "warning" if "⚠️" in message else "info")

                        if not run_contract_report_all(
                            _name, _period, root_id, cfg_for_period(_region, _period), report_log,
                        ):
                            raise RuntimeError("清潔承攬／其他承攬費申報執行失敗")

            except Exception as e:
                import traceback
                _step_failed, _step_error = True, str(e)
                st.error(f"❌ {e}")
                add_log(f"執行失敗：{e}", "error")
                add_log(traceback.format_exc(), "error")

    # 每執行完一項功能記一筆：何時、哪個地區期別、什麼功能、成功或失敗
    _unified_log.write(system=_system, function=_func, run_type="手動（Python）", area=_name or "",
                       period=_period, status="失敗" if _step_failed else "成功", message=_step_error,
                       operator=str(st.session_state.get("username", "") or ""))

    from modules.period_inventory import drop_area

    queue = [item for item in st.session_state.get("execution_queue", []) if isinstance(item, dict)]
    if queue and queue[0] == current_item:
        queue.pop(0)
    if _step_failed:
        # 同一地區後續功能有前後相依，失敗就停；其他地區照常執行
        queue, dropped = drop_area(queue, _name)
        if dropped:
            add_log(f"【{_name}】已停止後續 {dropped} 項功能", "warning")
        if current_item.get("one_click"):
            # 失敗原因取該步驟自己記的 ❌ 訊息（例如「❌ 01專員請款 失敗：…」），比外層的「執行失敗」清楚
            _reason = next(
                (_re.sub(r"^\[[\d:]+\]\s*(❌\s*)+", "", str(e)) for e in reversed(list(st.session_state.logs))
                 if "❌" in str(e) and not any(k in str(e) for k in ("執行失敗", "一鍵執行", "Traceback"))),
                _step_error or "請看上方錯誤訊息",
            )
            add_log(
                f"❌【{_name}】一鍵執行停在 {_func}：{_reason}。"
                "修正後再按一次「⑩ 一鍵執行」，會從這一步接續（已完成的步驟自動略過）",
                "error",
            )
    elif current_item.get("one_click") and not any(
            item.get("one_click") and item.get("area") == _name for item in queue):
        add_log(f"✅【{_name}】一鍵執行全部完成", "success")
    if queue:
        st.session_state["execution_queue"] = queue
        _next = queue[0]
        add_log(f"接續執行：【{_next['area']}】{_next['system']} {_next['function']}（剩 {len(queue)} 項）")
    else:
        st.session_state.pop("execution_queue", None)

    # 佇列尚有項目時，下一次 rerun 會接續執行。
    st.rerun()


# ═══════════════════════════════════════════════════════════
# █ 區塊9：UI — 排程設定
# ═══════════════════════════════════════════════════════════
st.markdown('<div class="card"><div class="card-title">⏰ 排程設定</div>', unsafe_allow_html=True)

def _format_days_for_input(value):
    if isinstance(value, list):
        return ",".join(str(d) for d in value)
    return str(value or "10,25")

def _get_gas_scheduler_url():
    import os
    url = str(_safe_secret("GAS_SCHEDULER_WEB_APP_URL", "") or "").strip()
    if url:
        return url
    return str(os.environ.get("GAS_SCHEDULER_WEB_APP_URL", "") or "").strip()

def _sync_gas_schedule_triggers():
    import requests
    url = _get_gas_scheduler_url()
    if not url:
        return {
            "success": False,
            "message": "尚未設定 GAS_SCHEDULER_WEB_APP_URL"
        }

    response = requests.post(
        url,
        params={"action": "syncTriggers"},
        timeout=60,
    )

    try:
        return response.json()
    except Exception:
        return {
            "success": False,
            "status_code": response.status_code,
            "message": response.text,
        }

def _dispatch_github_now_from_gas():
    import requests
    url = _get_gas_scheduler_url()
    if not url:
        return {
            "success": False,
            "message": "尚未設定 GAS_SCHEDULER_WEB_APP_URL"
        }

    response = requests.post(
        url,
        params={"action": "dispatchNow"},
        timeout=60,
    )

    try:
        return response.json()
    except Exception:
        return {
            "success": False,
            "status_code": response.status_code,
            "message": response.text,
        }

schedule = config.get("schedule", {}) or {}

# 2026-11 起排程改由 tool-system 統一管理：主控表（tool-system）「排程設定」分頁的
# salary_create_period 列（每月 10、25 日 10:00），由 Cloud Schedule Router 派送本 repo 的
# scheduler.yml。這裡不再建立 GAS Trigger，只保留「停用 GAS 排程」與「立即觸發」。
st.info(
    "排程已移到 tool-system 統一管理：主控表「排程設定」分頁的 "
    "`salary_create_period`（【金流對帳】建立期別資料夾與檔案，每月 10、25 日 10:00）。"
    "要改時間請改那張表，這裡不再建立 GAS Trigger。"
)

gas_enabled = bool(schedule.get("enabled", False))
st.caption(
    f"GAS 排程目前：{'⚠️ 仍啟用（請按下方按鈕停用，避免重複執行）' if gas_enabled else '已停用'}"
)

last_run = schedule.get("last_run", "")
last_result = schedule.get("last_result", "")
if last_run or last_result:
    st.caption(f"最近 GAS 排程同步：{last_run or '尚無'}")
    if last_result:
        st.caption(f"最近結果：{last_result}")

sc_btn1, sc_btn2 = st.columns(2)

with sc_btn1:
    disable_gas_clicked = st.button("🛑 停用 GAS 排程（刪除 GAS Trigger）", use_container_width=True)

with sc_btn2:
    dispatch_now_clicked = st.button("▶ 立即觸發 GitHub Actions", use_container_width=True)

if disable_gas_clicked:
    try:
        config["schedule"] = {**schedule, "enabled": False}
        save_config(config)
        add_log("GAS 排程已設為停用（enabled=false）", "success")

        # enabled=false 時，GAS syncScheduleTriggers() 會刪除既有的排程 Trigger
        sync_result = _sync_gas_schedule_triggers()
        if sync_result.get("success"):
            msg = sync_result.get("result", {}).get("message") or "GAS Trigger 已刪除"
            add_log(msg, "success")
            st.success(f"✅ GAS 排程已停用：{msg}")
        else:
            msg = sync_result.get("message") or str(sync_result)
            add_log(f"GAS Trigger 刪除失敗：{msg}", "warning")
            st.warning(
                f"⚠️ 已設為停用（時間到 GAS 也會略過），但刪除 GAS Trigger 失敗：{msg}。"
                "可到 Apps Script →「觸發條件」手動刪除 runScheduledGithubAction。"
            )
    except Exception as e:
        st.error(f"❌ {e}")
        add_log(f"停用 GAS 排程失敗：{e}", "error")

if dispatch_now_clicked:
    try:
        dispatch_result = _dispatch_github_now_from_gas()
        if dispatch_result.get("success"):
            add_log("已立即觸發 GitHub Actions", "success")
            st.success("✅ 已立即觸發 GitHub Actions")
        else:
            msg = dispatch_result.get("message") or str(dispatch_result)
            add_log(f"立即觸發失敗：{msg}", "error")
            st.error(f"❌ 立即觸發失敗：{msg}")
    except Exception as e:
        st.error(f"❌ {e}")
        add_log(f"立即觸發失敗：{e}", "error")

st.markdown('</div>', unsafe_allow_html=True)


# ═══════════════════════════════════════════════════════════
# █ 區塊10：UI — 地區設定
# ═══════════════════════════════════════════════════════════

REGION_FIELDS = [
    ("root_folder_id",        "根目錄 ID"),
    ("allowance_id",          "請款 ID"),
    ("salary_id",             "薪資 ID"),
    ("roster_id",             "名冊 ID"),
    ("mail_id",               "承攬服務費 mail ID"),
    ("contract_report_id",    "承攬費申報試算表 ID"),
    ("contract_report_sheet", "承攬費申報工作表名稱"),
    ("revenue_summary_id",    "營收總表 ID"),
]

with st.expander("⚙️ 地區設定", expanded=False):
    col_hdr, col_add = st.columns([3, 1])
    with col_add:
        if st.button("➕ 新增地區", use_container_width=True):
            st.session_state.adding_region  = True
            st.session_state.editing_region = None

    if st.session_state.adding_region:
        with st.form("add_region_form"):
            st.markdown("**新增地區**")
            new_name      = st.text_input("地區名稱", placeholder="台北")
            new_root      = st.text_input("根目錄 ID")
            new_allowance = st.text_input("請款 ID")
            new_salary    = st.text_input("薪資 ID")
            new_roster    = st.text_input("名冊 ID")
            new_mail      = st.text_input("承攬服務費 mail ID")
            new_contract_report_id    = st.text_input("承攬費申報試算表 ID")
            new_contract_report_sheet = st.text_input("承攬費申報工作表名稱")
            new_revenue_summary_id     = st.text_input("營收總表 ID")

            s1, s2 = st.columns(2)
            with s1:
                submitted = st.form_submit_button("💾 儲存", use_container_width=True)
            with s2:
                cancelled = st.form_submit_button("✕ 取消", use_container_width=True)

            if submitted:
                if not new_name or not new_root:
                    st.error("地區名稱和根目錄 ID 為必填")
                elif any(r["name"] == new_name for r in regions):
                    st.error(f"地區「{new_name}」已存在，請勿重複新增")
                else:
                    with st.spinner(f"儲存地區「{new_name}」中..."):
                        regions.append({
                            "name":           new_name,
                            "root_folder_id": new_root,
                            "allowance_id":   new_allowance,
                            "salary_id":      new_salary,
                            "roster_id":      new_roster,
                            "mail_id":        new_mail,
                            "contract_report_id":    new_contract_report_id,
                            "contract_report_sheet": new_contract_report_sheet,
                            "revenue_summary_id":     new_revenue_summary_id,
                        })
                        config["regions"] = regions
                        save_config(config)
                        init_msg = ""
                        try:
                            from modules.master_sheet import init_region_sheet
                            is_new   = init_region_sheet(new_name)
                            init_msg = f"主控試算表：【{new_name}】工作表{'已建立' if is_new else '已存在'}"
                        except Exception as e:
                            init_msg = f"主控試算表初始化失敗：{e}"
                    add_log(f"新增地區：{new_name}", "success")
                    add_log(init_msg, "success" if "已建立" in init_msg or "已存在" in init_msg else "warning")
                    st.success(f"✅ 地區「{new_name}」已儲存")
                    st.session_state.adding_region = False
                    st.rerun()

            if cancelled:
                st.session_state.adding_region = False
                st.rerun()

    for i, region in enumerate(regions):
        name    = region.get("name", f"地區{i+1}")
        all_set = all(region.get(f) for f, _ in REGION_FIELDS)
        badge   = '<span class="badge-ok">已設定</span>' if all_set else '<span class="badge-err">未完整</span>'

        if st.session_state.editing_region == name:
            with st.form(f"edit_{name}_{i}"):
                st.markdown(f"**編輯：{name}**")
                e_name      = st.text_input("地區名稱", value=name)
                e_root      = st.text_input("根目錄 ID",  value=region.get("root_folder_id", ""))
                e_allowance = st.text_input("請款 ID",    value=region.get("allowance_id",   ""))
                e_salary    = st.text_input("薪資 ID",    value=region.get("salary_id",      ""))
                e_roster    = st.text_input("名冊 ID",    value=region.get("roster_id",      ""))
                e_mail      = st.text_input("承攬服務費 mail ID", value=region.get("mail_id", ""))
                e_contract_report_id    = st.text_input(
                    "承攬費申報試算表 ID", value=region.get("contract_report_id", ""))
                e_contract_report_sheet = st.text_input(
                    "承攬費申報工作表名稱", value=region.get("contract_report_sheet", ""))
                e_revenue_summary_id = st.text_input(
                    "營收總表 ID", value=region.get("revenue_summary_id", ""))

                es1, es2 = st.columns(2)
                with es1:
                    save_edit   = st.form_submit_button("💾 儲存", use_container_width=True)
                with es2:
                    cancel_edit = st.form_submit_button("✕ 取消", use_container_width=True)

                if save_edit:
                    regions[i] = {
                        "name":           e_name,
                        "root_folder_id": e_root,
                        "allowance_id":   e_allowance,
                        "salary_id":      e_salary,
                        "roster_id":      e_roster,
                        "mail_id":        e_mail,
                        "contract_report_id":    e_contract_report_id,
                        "contract_report_sheet": e_contract_report_sheet,
                        "revenue_summary_id":     e_revenue_summary_id,
                    }
                    config["regions"] = regions
                    save_config(config)
                    add_log(f"更新地區：{e_name}", "success")
                    st.session_state.editing_region = None
                    st.rerun()

                if cancel_edit:
                    st.session_state.editing_region = None
                    st.rerun()
        else:
            detail_html = ""
            for field, label in REGION_FIELDS:
                val    = region.get(field, "")
                status = "✅" if val else "❌ 未設定"
                short  = val[:22] + "..." if len(val) > 22 else val
                detail_html += f'<div class="detail-row"><strong>{label}</strong>：{status} {short}</div>'

            st.markdown(f"""
            <div class="region-card">
              <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
                <strong style="color:#0a4b6e;">🏷️ {name}</strong>{badge}
              </div>
              {detail_html}
            </div>
            """, unsafe_allow_html=True)

            rc1, rc2, rc3 = st.columns([3, 1, 1])
            with rc2:
                if st.button("📝 編輯", key=f"edit_{i}", use_container_width=True):
                    st.session_state.editing_region = name
                    st.session_state.adding_region  = False
                    st.rerun()
            with rc3:
                if st.button("🗑️ 刪除", key=f"del_{i}", use_container_width=True):
                    regions.pop(i)
                    config["regions"] = regions
                    save_config(config)
                    add_log(f"刪除地區：{name}", "warning")
                    st.rerun()



# ═══════════════════════════════════════════════════════════
# █ 區塊10-B：UI — 大掃除日期
# ═══════════════════════════════════════════════════════════
with st.expander("🧹 大掃除日期"):
    st.caption(
        "前置作業執行時，自動寫入各區清潔承攬檔「薪資表」「專案薪資表」的 B2006～B2008。"
        "大掃除最後一天當天仍算大掃除，隔天起恢復一般費率。"
    )
    try:
        from modules import cleanup_dates as _cd
        from modules.master_sheet import MASTER_SHEET_ID as _cd_sheet
        _cd_current = _load_cleanup_dates()
        if _cd_current:
            st.info(
                f"目前設定：大掃除1 {_cd._fmt(_cd_current.stage1_start)} 起、"
                f"大掃除2 {_cd._fmt(_cd_current.stage2_start)} 起、"
                f"最後一天 {_cd._fmt(_cd_current.last_day)}"
            )
        _cd_today = datetime.now(ZoneInfo("Asia/Taipei")).date()
        _cd_default_year = _cd_today.year if _cd_today.month >= 6 else _cd_today.year - 1
        d1, d2, d3 = st.columns(3)
        with d1:
            _cd_s1 = st.date_input(
                "大掃除1開始（B2006）",
                value=_cd_current.stage1_start if _cd_current else date(_cd_default_year, 12, 15),
                key="cleanup_stage1",
            )
        with d2:
            _cd_s2 = st.date_input(
                "大掃除2開始（B2007）",
                value=_cd_current.stage2_start if _cd_current else date(_cd_default_year + 1, 1, 21),
                key="cleanup_stage2",
            )
        with d3:
            _cd_last = st.date_input(
                "大掃除最後一天（B2008）",
                value=_cd_current.last_day if _cd_current else date(_cd_default_year + 1, 2, 4),
                key="cleanup_last",
            )
        if st.button("💾 儲存大掃除日期", use_container_width=True):
            _cd_new = _cd.CleanupDates(_cd_s1, _cd_s2, _cd_last)
            if _cd_new.errors():
                st.error("；".join(_cd_new.errors()))
            else:
                _cd.save(_cd_sheet, _cd_new)
                _load_cleanup_dates.clear()
                add_log(
                    f"大掃除日期已儲存：{_cd._fmt(_cd_s1)}／{_cd._fmt(_cd_s2)}／{_cd._fmt(_cd_last)}",
                    "success",
                )
                st.success("✅ 已儲存，下次各區前置作業會自動寫入")
    except Exception as e:
        st.error(f"大掃除日期讀取／儲存失敗：{e}")

# ═══════════════════════════════════════════════════════════
# █ 區塊11：UI — 系統維護
# ═══════════════════════════════════════════════════════════
with st.expander("🔧 系統維護"):
    st.caption("Service Account Drive 空間滿時，點此清理佔用的檔案")

    if "sa_files_list" not in st.session_state:
        st.session_state.sa_files_list = []

    if st.button("🔍 列出 Service Account 擁有的檔案", use_container_width=True):
        with st.spinner("查詢中..."):
            try:
                from modules.auth import get_drive_service
                drive = get_drive_service()
                res   = drive.files().list(
                    q="'me' in owners and trashed=false",
                    fields="files(id, name, mimeType)",
                    pageSize=100,
                    includeItemsFromAllDrives=True,
                    supportsAllDrives=True,
                ).execute()
                files = res.get("files", [])
                st.session_state.sa_files_list = files
                if files:
                    st.warning(f"找到 {len(files)} 個 Service Account 擁有的檔案：")
                    for f in files:
                        st.text(f"- {f['name']}")
                else:
                    st.success("Service Account 沒有擁有任何檔案，空間正常")
            except Exception as e:
                st.error(f"查詢失敗：{e}")

    if st.session_state.sa_files_list:
        if st.button("🗑️ 刪除以上所有檔案（清理空間）", type="primary", use_container_width=True):
            with st.spinner("清理中..."):
                try:
                    from modules.auth import get_drive_service
                    drive = get_drive_service()
                    for f in st.session_state.sa_files_list:
                        drive.files().delete(fileId=f["id"], supportsAllDrives=True).execute()
                        add_log(f"已刪除：{f['name']}", "warning")
                    st.session_state.sa_files_list = []
                    add_log("Service Account 空間清理完成，可以重新執行建立期別", "success")
                    st.success("✅ 清理完成！")
                except Exception as e:
                    st.error(f"清理失敗：{e}")

# ═══════════════════════════════════════════════════════════
# █ 區塊12：UI — Drive 授權設定
# ═══════════════════════════════════════════════════════════
with st.expander("🔑 Drive 授權設定"):
    st.markdown("""
**操作流程：**
1. Google Cloud Console：若目前 OAuth Client 已失效才需要重建（類型選 **Web application**），並在「授權的重新導向 URI」加入下方顯示的網址
2. 貼上 Client ID / Client Secret（沿用既有 client 就貼現有的）
3. 點擊產生的授權連結 → 用 jenny@lemonclean.com.tw 登入 → 按同意
4. Google 導回本頁，會請你再輸入一次 Client Secret 完成換 token
5. 複製結果貼到 Streamlit Cloud 後台 Secrets 的 `[oauth_drive]`
6. Reboot app 讓新 secrets 生效
    """)

    redirect_uri = str(_safe_secret("APP_BASE_URL", "") or "").rstrip("/")
    if not redirect_uri:
        st.warning("尚未設定 secrets 的 APP_BASE_URL（這個 app 的網址），請先設定，並在 Google Console 的重新導向 URI 加入同一個網址。")
    else:
        st.caption(f"授權的重新導向 URI 請設定為：`{redirect_uri}`")

    qp = st.query_params

    if "code" in qp:
        import base64, json
        code = qp.get("code")
        state_raw = qp.get("state", "")
        try:
            decoded = json.loads(base64.urlsafe_b64decode(state_raw.encode()).decode())
            returned_client_id = decoded.get("client_id", "")
        except Exception:
            returned_client_id = ""

        st.info("已從 Google 取得授權碼，請再輸入一次 Client Secret 完成換 token（Client Secret 基於安全性不會透過網址傳遞）。")
        confirm_client_id = st.text_input("Client ID", value=returned_client_id, key="oauth_confirm_client_id")
        confirm_client_secret = st.text_input("Client Secret", type="password", key="oauth_confirm_client_secret")

        cc1, cc2 = st.columns(2)
        with cc1:
            do_exchange = st.button("🔁 換取 Token", use_container_width=True)
        with cc2:
            do_cancel = st.button("✕ 取消", use_container_width=True)

        if do_cancel:
            st.query_params.clear()
            st.rerun()

        if do_exchange:
            if not confirm_client_id or not confirm_client_secret:
                st.error("請輸入 Client ID 與 Client Secret")
            else:
                try:
                    import requests as _requests
                    resp = _requests.post(
                        "https://oauth2.googleapis.com/token",
                        data={
                            "code": code,
                            "client_id": confirm_client_id,
                            "client_secret": confirm_client_secret,
                            "redirect_uri": redirect_uri,
                            "grant_type": "authorization_code",
                        },
                        timeout=30,
                    )
                    resp.raise_for_status()
                    token_data = resp.json()
                    refresh_token = token_data.get("refresh_token")
                    st.query_params.clear()
                    if not refresh_token:
                        st.warning(
                            "Google 沒有回傳 refresh_token，通常是這個帳號先前已授權過。"
                            "請先到 https://myaccount.google.com/permissions 移除舊授權後再重試一次。"
                        )
                    else:
                        st.success("✅ 已取得新授權，請把以下貼到 Secrets 的 [oauth_drive]，貼完記得 Reboot app：")
                        st.code(
                            "[oauth_drive]\n"
                            f'client_id = "{confirm_client_id}"\n'
                            f'client_secret = "{confirm_client_secret}"\n'
                            f'refresh_token = "{refresh_token}"\n'
                            'token_uri = "https://oauth2.googleapis.com/token"\n',
                            language="toml",
                        )
                except Exception as e:
                    st.error(f"換取 token 失敗：{e}")

    else:
        oauth_client_id = st.text_input("Client ID", key="oauth_setup_client_id")
        oauth_client_secret = st.text_input("Client Secret", type="password", key="oauth_setup_client_secret")

        if st.button("🔗 產生授權連結", use_container_width=True, disabled=not redirect_uri):
            if not oauth_client_id or not oauth_client_secret:
                st.error("請先輸入 Client ID 與 Client Secret")
            else:
                import base64, json, secrets as _secrets
                from urllib.parse import urlencode
                nonce = _secrets.token_urlsafe(8)
                state_payload = base64.urlsafe_b64encode(
                    json.dumps({"client_id": oauth_client_id, "n": nonce}).encode()
                ).decode()
                params = {
                    "response_type": "code",
                    "client_id": oauth_client_id,
                    "redirect_uri": redirect_uri,
                    "scope": "https://www.googleapis.com/auth/drive https://www.googleapis.com/auth/spreadsheets",
                    "access_type": "offline",
                    "prompt": "consent",
                    "state": state_payload,
                }
                auth_url = "https://accounts.google.com/o/oauth2/v2/auth?" + urlencode(params)
                st.link_button("➡️ 點此前往 Google 登入同意", auth_url, use_container_width=True)
