import json
from datetime import date

from generate_landing import generate


def read_lines(paths):
    return [line for p in paths for line in open(p)]


def test_layout_and_counts(tmp_path):
    files = generate(tmp_path, days=3, files_per_day=2, rows_per_file=100)
    assert len(files) == 6
    assert (tmp_path / "ndc" / "ndc_reference.csv").exists()
    assert (tmp_path / "pharmacies" / "pharmacies.csv").exists()
    assert sorted(p.name for p in (tmp_path / "rx_claims").iterdir()) == \
        ["2026-11-01", "2026-11-02", "2026-11-03"]
    assert len(read_lines(files)) == 600


def test_copay_field_appears_from_day_three(tmp_path):
    files = generate(tmp_path, days=3, start=date(2026, 11, 1))
    by_day = {}
    for p in files:
        for line in open(p):
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            by_day.setdefault(p.parent.name, set()).update(rec)
    assert "copay_amount" not in by_day["2026-11-01"] | by_day["2026-11-02"]
    assert "copay_amount" in by_day["2026-11-03"]


def test_feed_has_realistic_problems(tmp_path):
    lines = read_lines(generate(tmp_path, days=3))
    bad, text_qty, reversed_ = 0, 0, 0
    for line in lines:
        try:
            rec = json.loads(line)
        except ValueError:
            bad += 1
            continue
        text_qty += isinstance(rec["quantity"], str)
        reversed_ += rec["claim_status"] == "REVERSED"
    assert 0 < bad < len(lines) * 0.03
    assert text_qty > 0 and reversed_ > 0


def test_repeatable(tmp_path):
    a = read_lines(generate(tmp_path / "a", days=1))
    b = read_lines(generate(tmp_path / "b", days=1))
    assert a == b
