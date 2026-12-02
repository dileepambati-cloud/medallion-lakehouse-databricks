"""
Silver data-quality rules ("expectations").

Each rule is a Spark SQL boolean expression over the parsed columns that
must be TRUE for a row to reach silver. A row failing any rule goes to the
quarantine table with the names of every rule it broke.

The same names / expressions are used by the Databricks DLT version of the
pipeline (@dlt.expect_all_or_drop), so local tests and the managed pipeline
enforce exactly the same contract.
"""

CLAIM_STATUSES = ("PAID", "REJECTED", "REVERSED")

# name -> SQL expression that must be true
RX_CLAIM_RULES = {
    "valid_json":           "_parsed IS NOT NULL AND claim_id IS NOT NULL",
    "member_id_format":     "member_id RLIKE '^M[0-9]{6}$'",
    "pharmacy_id_format":   "pharmacy_id RLIKE '^PH[0-9]{4}$'",
    "ndc_format":           "ndc RLIKE '^[0-9]{5}-[0-9]{4}-[0-9]{2}$'",
    "quantity_is_number":   "quantity_int IS NOT NULL",
    "days_supply_positive": "days_supply_int > 0",
    "fill_date_valid":      "fill_date_d IS NOT NULL AND fill_date_d <= to_date(_ingested_at)",
    "known_status":         "claim_status IN ({})".format(", ".join(f"'{s}'" for s in CLAIM_STATUSES)),
    "costs_not_negative":   "ingredient_cost_d >= 0 AND dispensing_fee_d >= 0",
    # reversals are the only rows allowed a negative quantity
    "quantity_sign_matches_status": "(claim_status = 'REVERSED') = (quantity_int < 0)",
}


def failed_rules_expr(rules=None):
    """
    SQL expression returning array<string> of the rule names a row fails.
    NULL results count as failures (a rule that can't be evaluated didn't pass).
    """
    rules = rules or RX_CLAIM_RULES
    parts = [f"CASE WHEN coalesce(({expr}), false) THEN NULL ELSE '{name}' END"
             for name, expr in rules.items()]
    return f"filter(array({', '.join(parts)}), x -> x IS NOT NULL)"
