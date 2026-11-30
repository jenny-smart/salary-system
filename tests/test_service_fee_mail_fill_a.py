import importlib
import sys
import types


def _load():
    for name in ("gspread",):
        if name not in sys.modules:
            try:
                importlib.import_module(name)
            except ImportError:
                fake = types.ModuleType(name)
                fake.Spreadsheet = object
                fake.Worksheet = object
                fake.WorksheetNotFound = type("WorksheetNotFound", (Exception,), {})
                sys.modules[name] = fake
    return importlib.import_module("modules.service_fee_mail")


class FakeSS:
    def __init__(self):
        self.requests = []

    def batch_update(self, body):
        self.requests.extend(body["requests"])


class FakeWS:
    title = "202611-2"
    id = 42

    def __init__(self, a_col):
        self.a_col = a_col  # list of values for A2..
        self.spreadsheet = FakeSS()

    def get(self, rng, value_render_option=None):
        col, rows = rng.split(":")
        start = int(col[1:])
        end = int(rows[1:])
        out = []
        for r in range(start, end + 1):
            i = r - 2
            out.append([self.a_col[i]] if i < len(self.a_col) and self.a_col[i] else [])
        return out


def _dest(req):
    d = req["copyPaste"]["destination"]
    return d["startRowIndex"] + 1, d["endRowIndex"]


def test_fills_blank_a_cells_down_to_last_b_row():
    m = _load()
    ws = FakeWS(["=VLOOKUP(B2,mail!A:B,2,0)", "=VLOOKUP(B3,mail!A:B,2,0)", "x@a.com"])
    filled = m._fill_a_column(ws, 7)
    assert filled == 3
    (req,) = ws.spreadsheet.requests
    assert req["copyPaste"]["source"]["startRowIndex"] == 1
    assert req["copyPaste"]["pasteType"] == "PASTE_FORMULA"
    assert _dest(req) == (5, 7)


def test_nothing_to_fill():
    m = _load()
    ws = FakeWS(["=F(B2)", "=F(B3)"])
    assert m._fill_a_column(ws, 3) == 0
    assert ws.spreadsheet.requests == []


def test_arrayformula_is_left_alone():
    m = _load()
    ws = FakeWS(["=ARRAYFORMULA(VLOOKUP(B2:B,mail!A:B,2,0))"])
    assert m._fill_a_column(ws, 6) == 0
    assert ws.spreadsheet.requests == []


def test_uses_formula_below_when_range_is_blank():
    m = _load()
    ws = FakeWS(["", "", "", "=F(B5)"])
    assert m._fill_a_column(ws, 3) == 2
    (req,) = ws.spreadsheet.requests
    assert req["copyPaste"]["source"]["startRowIndex"] == 4
    assert _dest(req) == (2, 3)
