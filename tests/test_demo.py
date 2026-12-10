from pipeline import demo

def test_demo():
    rows=list(demo())
    assert len(rows)==10000
    assert len({r[0] for r in rows})==10000
    assert rows==list(demo())
    assert all(r[2] and r[3] for r in rows)
