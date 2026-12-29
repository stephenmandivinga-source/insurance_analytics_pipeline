# Silver central_quarantine: bad-row INDEX per table (source_table + grain_key point into bronze; severity drop|warning, violated rule names; 24h dedup), 18 registry-driven append flows — replay by re-dropping corrected files into the S3 source path.
from pyspark import pipelines as dp

from transformations.utils.constraints import (
    bad_rows_predicate,
    quarantine_envelope,
    get_policy_holder_rules,
    get_policies_rules,
    get_coverage_rules,
    get_riders_endorsement_rules,
    get_underwriting_logs_rules,
    get_risk_classifications_rules,
    get_beneficiaries_rules,
    get_policy_status_history_rules,
    get_geographic_risk_zones_rules,
    get_product_catalog_rules,
    get_claim_master_rules,
    get_claim_assessments_rules,
    get_claim_reserves_ledger_rules,
    get_claim_disbursements_rules,
    get_premiums_schedule_rules,
    get_reinsurance_treaties_rules,
    get_reinsurance_retention_limits_rules,
    get_agent_commission_structures_rules,
)

dp.create_streaming_table(
    name="insurance.silver.central_quarantine",
    comment="Centralized quarantine INDEX for all 18 silver tables: grain key (pointer into immutable all-strings bronze), severity (drop rows are excluded from silver; warning rows are flagged but still loaded), violated rule names, typed values for diagnosis, arrival time. Raw values live only in bronze — recover via source_table + grain_key. Duplicate bad keys within the 24h watermark are captured once; older re-captures are kept as audit history.",
    cluster_by=["source_table"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true",
    },
)

QUARANTINE_TABLES = {
    "policy_holders": (get_policy_holder_rules, "customer_id"),
    "policies": (get_policies_rules, "policy_number"),
    "coverages": (get_coverage_rules, "coverage_id"),
    "riders_and_endorsements": (get_riders_endorsement_rules, "rider_id"),
    "underwriting_logs": (get_underwriting_logs_rules, "log_id"),
    "risk_classifications": (get_risk_classifications_rules, "risk_class_id"),
    "beneficiaries": (get_beneficiaries_rules, "beneficiary_id"),
    "policy_status_history": (get_policy_status_history_rules, "history_id"),
    "geographic_risk_zones": (get_geographic_risk_zones_rules, "zone_id"),
    "product_catalog": (get_product_catalog_rules, "product_id"),
    "claim_master": (get_claim_master_rules, "claim_id"),
    "claim_assessments": (get_claim_assessments_rules, "assessment_id"),
    "claim_reserver_ledger": (get_claim_reserves_ledger_rules, "reserve_id"),
    "claim_disbursements": (get_claim_disbursements_rules, "disbursement_id"),
    "premiums_schedule": (get_premiums_schedule_rules, "schedule_id"),
    "reinsurance_treaties": (get_reinsurance_treaties_rules, "treaty_id"),
    "reinsurance_retention_limits": (get_reinsurance_retention_limits_rules, "limit_id"),
    "agent_commission_structures": (get_agent_commission_structures_rules, "agent_id"),
}


def register_quarantine_flow(table_name, get_rules, grain_id):
    """One quarantine flow: typed view -> bad-rows filter (drop OR warning) -> severity-attributed envelope -> watermark dedup on (source_table, grain_key)."""
    @dp.append_flow(
        target="insurance.silver.central_quarantine",
        name=f"{table_name}_quarantine_flow",
    )
    def quarantine_flow():
        rules = get_rules()
        bad_df = (
            spark.readStream.table(f"{table_name}_typed_view")
            .filter(bad_rows_predicate(rules))
        )
        return (
            quarantine_envelope(bad_df, table_name, rules, grain_id)
            .withWatermark("quarantined_at", "24 hours")
            .dropDuplicatesWithinWatermark(["source_table", "grain_key"])
        )


for table_name, (get_rules, grain_id) in QUARANTINE_TABLES.items():
    register_quarantine_flow(table_name, get_rules, grain_id)
