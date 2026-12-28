# Utils constraints: the rulebook — per-table drop/warning rule registries, @apply_rules decorator, DUPLICATE_UNIQUE_KEYS registry, quarantine-v2 index helpers (enforcement and quarantine share one rule list; the quarantine index covers drop AND warning violations, severity_column tells them apart).
from pyspark import pipelines as dp
from pyspark.sql.functions import col, concat_ws, current_timestamp, expr, lit, struct, to_json, when

DUPLICATE_UNIQUE_KEYS = [
    {"table": "policy_holders", "key": "NationalID", "entity": "CustomerID", "label": "national_id"},
]

def get_policy_holder_rules():
    return [
        {"name": "valid_customer_id", "constraint": "customer_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "customer_id <> 'CustomerID'", "tag": "drop"},
        {"name": "valid_full_name", "constraint": "first_name IS NOT NULL", "tag": "drop"},
        {"name": "valid_gender", "constraint": "gender IN ('Male', 'Female', 'Other')", "tag": "drop"},
        {"name": "valid_dob", "constraint": "date_of_birth IS NOT NULL", "tag": "warning"},
        {"name": "valid_national_id", "constraint": "national_id IS NOT NULL", "tag": "drop"},
        {"name": "valid_region", "constraint": "geographic_region IS NOT NULL", "tag": "warning"}
    ]

def get_policies_rules():
    return [
        {"name": "valid_policy_number", "constraint": "policy_number IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "policy_number <> 'PolicyNumber'", "tag": "drop"},
        {"name": "valid_inception_date", "constraint": "inception_date IS NOT NULL", "tag": "warning"},
        {"name": "valid_expiry_date", "constraint": "expiry_date > inception_date", "tag": "warning"},
        {"name": "valid_product_id", "constraint": "product_id IS NOT NULL", "tag": "drop"},
        {"name": "valid_policy_status", "constraint": "policy_status IN ('Active', 'Lapsed', 'Claimed', 'Terminated', 'Suspended')", "tag": "drop"}
    ]

def get_coverage_rules():
    return [
        {"name": "valid_coverage_id", "constraint": "coverage_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "coverage_id <> 'CoverageID'", "tag": "drop"},
        {"name": "valid_sum_assured", "constraint": "sum_assured_zar IS NOT NULL AND sum_assured_zar > 0", "tag": "warning"}
    ]

def get_riders_endorsement_rules():
    return [
        {"name": "valid_rider_id", "constraint": "rider_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "rider_id <> 'RiderID'", "tag": "drop"}
    ]

def get_underwriting_logs_rules():
    return [
        {"name": "valid_log_id", "constraint": "log_id IS NOT NULL", "tag": "drop"},
        {"name": "valid_risk_score", "constraint": "underwriter_risk_score BETWEEN 1 AND 100", "tag": "warning"}
    ]

def get_risk_classifications_rules():
    return [
        {"name": "valid_risk_class_id", "constraint": "risk_class_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "risk_class_id <> 'RiskClassID'", "tag": "drop"},
        {"name": "valid_smoker_status", "constraint": "smoker_status IN ('Y', 'N')", "tag": "drop"}
    ]

def get_beneficiaries_rules():
    return [
        {"name": "valid_beneficiary_id", "constraint": "beneficiary_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "beneficiary_id <> 'BeneficiaryID'", "tag": "drop"},
        {"name": "valid_full_name", "constraint": "first_name IS NOT NULL", "tag": "warning"},
        {"name": "valid_allocation", "constraint": "allocation_percentage BETWEEN 0 AND 100", "tag": "warning"}
    ]

def get_policy_status_history_rules():
    return [
        {"name": "valid_history_id", "constraint": "history_id IS NOT NULL", "tag": "drop"}
    ]

def get_geographic_risk_zones_rules():
    return [
        {"name": "valid_zone_id", "constraint": "zone_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "zone_id <> 'ZoneID'", "tag": "drop"},
        {"name": "valid_postal_code", "constraint": "postal_code IS NOT NULL", "tag": "warning"}
    ]

def get_product_catalog_rules():
    return [
        {"name": "valid_product_id", "constraint": "product_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "product_id <> 'ProductID'", "tag": "drop"}
    ]

def get_claim_master_rules():
    return [
        {"name": "valid_claim_id", "constraint": "claim_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "claim_id <> 'ClaimID'", "tag": "drop"},
        {"name": "valid_incident_date", "constraint": "incident_date IS NOT NULL", "tag": "warning"},
        {"name": "valid_notification_date", "constraint": "notification_date IS NOT NULL", "tag": "warning"},
        {"name": "valid_claim_status", "constraint": "current_status IN ('Under Review', 'Approved', 'Repudiated', 'Paid')", "tag": "drop"}
    ]

def get_claim_assessments_rules():
    return [
        {"name": "valid_assessment_id", "constraint": "assessment_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "assessment_id <> 'AssessmentID'", "tag": "drop"}
    ]

def get_claim_reserves_ledger_rules():
    return [
        {"name": "valid_reserve_id", "constraint": "reserve_id IS NOT NULL", "tag": "drop"}
    ]

def get_claim_disbursements_rules():
    return [
        {"name": "valid_disbursement_id", "constraint": "disbursement_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "disbursement_id <> 'DisbursementID'", "tag": "drop"},
        {"name": "valid_paid_amount", "constraint": "paid_amount_zar IS NOT NULL AND paid_amount_zar > 0", "tag": "warning"},
        {"name": "valid_disbursement_date", "constraint": "disbursement_date IS NOT NULL", "tag": "warning"}
    ]

def get_premiums_schedule_rules():
    return [
        {"name": "valid_schedule_id", "constraint": "schedule_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "schedule_id <> 'ScheduleID'", "tag": "drop"},
        {"name": "valid_due_date", "constraint": "due_date IS NOT NULL", "tag": "warning"},
        {"name": "valid_expected_amount", "constraint": "expected_amount_zar IS NOT NULL AND expected_amount_zar > 0", "tag": "warning"}
    ]

def get_reinsurance_treaties_rules():
    return [
        {"name": "valid_treaty_id", "constraint": "treaty_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "treaty_id <> 'TreatyID'", "tag": "drop"},
        {"name": "valid_treaty_name", "constraint": "treaty_name IS NOT NULL", "tag": "warning"}
    ]

def get_reinsurance_retention_limits_rules():
    return [
        {"name": "valid_limit_id", "constraint": "limit_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "limit_id <> 'LimitID'", "tag": "drop"},
        {"name": "valid_max_retention", "constraint": "max_retention_amount_zar IS NOT NULL AND max_retention_amount_zar > 0", "tag": "warning"}
    ]

def get_agent_commission_structures_rules():
    return [
        {"name": "valid_agent_id", "constraint": "agent_id IS NOT NULL", "tag": "drop"},
        {"name": "not_header_artifact", "constraint": "agent_id <> 'AgentID'", "tag": "drop"}
    ]

def apply_rules(rules):
    def decorator(func):
        for rule in rules:
            name = rule["name"]
            constraint = rule["constraint"]
            tag = rule["tag"]
            
            if tag == "drop":
                func = dp.expect_or_drop(name, constraint)(func)
            elif tag == "warning":
                func = dp.expect(name, constraint)(func)
        return func
    return decorator


def bad_rows_predicate(rules):
    """SQL predicate matching rows that violate at least one rule, drop OR warning (IS NOT TRUE so NULL fails) — keeps quarantine and enforcement on one rule list."""
    violations = [f"({rule['constraint']}) IS NOT TRUE" for rule in rules]
    return " OR ".join(violations) if violations else "FALSE"


def severity_column(rules):
    """Row severity for the quarantine index: 'drop' when a drop rule fails (row excluded from silver), 'warning' when only warning rules fail (row still flows to silver)."""
    drop_pred = bad_rows_predicate([rule for rule in rules if rule["tag"] == "drop"])
    return when(expr(drop_pred), lit("drop")).otherwise(lit("warning"))


TABLE_ID_COLUMNS = {
    "policy_holders": "customer_id",
    "policies": "policy_number",
    "coverages": "coverage_id",
    "riders_and_endorsements": "rider_id",
    "underwriting_logs": "log_id",
    "risk_classifications": "risk_class_id",
    "beneficiaries": "beneficiary_id",
    "policy_status_history": "history_id",
    "geographic_risk_zones": "zone_id",
    "product_catalog": "product_id",
    "claim_master": "claim_id",
    "claim_assessments": "assessment_id",
    "claim_reserver_ledger": "reserve_id",
    "claim_disbursements": "disbursement_id",
    "premiums_schedule": "schedule_id",
    "reinsurance_treaties": "treaty_id",
    "reinsurance_retention_limits": "limit_id",
    "agent_commission_structures": "agent_id",
}


def violated_rules_column(rules):
    """Comma-joined names of ALL rules this row violates, drop and warning (NULL when none), IS-NOT-TRUE semantics."""
    failed = [
        when(expr(f"({rule['constraint']}) IS NOT TRUE"), lit(rule["name"]))
        for rule in rules
    ]
    return concat_ws(", ", *failed) if failed else lit(None).cast("string")


def quarantine_envelope(bad_df, table_name, rules, grain_id):
    """Central-quarantine row set from violating typed rows: grain-key index into bronze, severity, rule attribution, typed_record JSON, arrival time (ingested_at when present keeps quarantine_rate_daily day-aligned)."""
    captured_at = bad_df["ingested_at"] if "ingested_at" in bad_df.columns else current_timestamp()
    return bad_df.select(
        lit(table_name).alias("source_table"),
        bad_df[grain_id].cast("string").alias("grain_key"),
        severity_column(rules).alias("severity"),
        violated_rules_column(rules).alias("violated_rules"),
        to_json(struct([col(c) for c in bad_df.columns])).alias("typed_record"),
        captured_at.alias("quarantined_at"),
    )

