from datetime import date

from modules.live_adjust_text import Order, derive_adjustments, parse_actual_hours, parse_people_hours
from modules.live_estimate import split_staff


def test_parse_people_hours():
    assert parse_people_hours("一般客減時 3人2小時") == (-1, 3, 2.0)
    assert parse_people_hours("專員回報加時1人2小時，待收") == (1, 1, 2.0)
    assert parse_people_hours("減兩人一小 政傑、語婷") == (-1, 2, 1.0)
    assert parse_people_hours("一般客加時") is None


def test_parse_actual_hours():
    assert parse_actual_hours("09-15（6H)") == 6
    assert parse_actual_hours("8：30~11：30（共三小）") == 3
    assert parse_actual_hours("9:00-16:00") is None


def test_placeholder_staff_ignored():
    assert split_staff("張志豪 X 檸檬人4 X 何語婷") == ["張志豪", "何語婷"]


def test_note_for_all_staff():
    o = Order("LC1", date(2026, 11, 12), "陳", ["A", "B", "C"], 8, "專員回報減時3人2小時，待退")
    res = derive_adjustments([o], [])
    assert res.adjustments == {("LC1", "A"): 6, ("LC1", "B"): 6, ("LC1", "C"): 6}


def test_note_one_person_resolved_by_cash_reporter():
    o = Order("LC2", date(2026, 11, 2), "陳玫町", ["偏翩", "游宜璇"], 4, "專員回報加時1人2小時，待收")
    cash = [dict(reporter="游宜璇", date="2026/11/02", customer="陳玫町", category="加減時",
                 reason="加時", actual_time="14:00～20:00", adjust="一般客加時")]
    res = derive_adjustments([o], cash)
    assert res.adjustments == {("LC2", "游宜璇"): 6}
    assert not res.unresolved


def test_skip_non_onsite_notes():
    o = Order("LC3", date(2026, 11, 2), "林", ["A", "B"], 4, "異動服務退款--服務前減時2人1小時，待退")
    assert derive_adjustments([o], []).adjustments == {}


def test_cash_actual_hours_for_whole_order():
    o = Order("LC4", date(2026, 11, 7), "Joanne 黃", ["劉士誠", "李佩蓉"], 8, "")
    cash = [dict(reporter="劉士誠", date="2026/11/07", customer="Joanne黃", category="加減時",
                 reason="客人刪減項目", actual_time="09-15（6H)", adjust="一般客減時")]
    assert derive_adjustments([o], cash).adjustments == {("LC4", "劉士誠"): 6, ("LC4", "李佩蓉"): 6}


def test_named_hours_in_note():
    from modules.live_adjust_text import parse_named_hours
    staff = ["黃柏維", "劉士誠"]
    assert parse_named_hours("2026/11/19 此單為黃柏維2.5小時＋士誠3.5小時", staff) == {"黃柏維": 2.5, "劉士誠": 3.5}
    o = Order("LC5", date(2026, 11, 17), "林", ["陳靜怡", "黃宥霖"], 3,
              "因靜怡身體不適異動服務時間，客戶退1人1小時$ 600\n靜怡2小時/宥霖3.5小時，11/20已退")
    assert derive_adjustments([o], []).adjustments == {("LC5", "陳靜怡"): 2, ("LC5", "黃宥霖"): 3.5}
