RETENTION_DAYS = 90


def purge_expired_quarantine():
    delete_sql = f"""
        DELETE FROM insurance.silver.central_quarantine
        WHERE quarantined_at < current_date() - INTERVAL {RETENTION_DAYS} DAYS
    """
    result = spark.sql(delete_sql).collect()
    metrics = [r.asDict() for r in result]
    print(f"quarantine retention purge (>{RETENTION_DAYS} days): {metrics}")
    return metrics


if __name__ == "__main__":
    purge_expired_quarantine()
