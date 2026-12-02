from lakehouse.expectations import CLAIM_STATUSES, RX_CLAIM_RULES, failed_rules_expr


def test_every_rule_appears_in_the_expression():
    expr = failed_rules_expr()
    for name in RX_CLAIM_RULES:
        assert f"'{name}'" in expr


def test_null_counts_as_failure():
    # a rule that evaluates to NULL (e.g. comparing a NULL date) must not pass
    assert "coalesce(" in failed_rules_expr({"x": "a > 1"})


def test_status_list_matches_feed():
    assert set(CLAIM_STATUSES) == {"PAID", "REJECTED", "REVERSED"}
    assert "'REVERSED'" in RX_CLAIM_RULES["known_status"]
