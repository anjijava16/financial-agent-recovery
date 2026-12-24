from evaluation import reference_model as m
from evaluation.load import percentile

# Table 2 of the paper: complete, halted, missing, wrong, stale, unbound
PUBLISHED = {
    "0000": (4, 0, 3, 3, 2, 6),
    "0010": (10, 0, 2, 2, 1, 0),
    "0100": (6, 0, 2, 2, 0, 5),
    "1000": (6, 0, 2, 1, 1, 5),
    "1101": (9, 6, 6, 1, 0, 5),
    "1110": (12, 0, 2, 1, 0, 0),
    "1111": (14, 1, 1, 1, 0, 0),
}


def test_reference_model_reproduces_every_published_row():
    rows = m.run_all()
    assert len(rows) == 240
    summary = m.summarise(rows)
    assert {k: tuple(summary[k].values()) for k in PUBLISHED} == PUBLISHED


def test_only_the_conflict_halts_under_full_controls():
    halted = [r["case"] for r in m.run_all() if r["controls"] == "1111" and not r["complete"]]
    assert halted == ["preexisting_conflict"]


def test_percentile_is_nearest_rank():
    values = [float(n) for n in range(1, 101)]
    assert [percentile(values, p) for p in (50, 95, 99)] == [50, 95, 99]
    assert percentile([7.0], 99) == 7
