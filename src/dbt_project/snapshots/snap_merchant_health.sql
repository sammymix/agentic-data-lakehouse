{% snapshot snap_merchant_health %}

{{
    config(
        target_schema = 'snapshots',
        unique_key    = 'merchant_id',
        strategy      = 'timestamp',
        updated_at    = 'updated_at',
    )
}}

/*
  Type 2 SCD snapshot of mart_merchant_health.

  Each time mart_merchant_health is rebuilt (updated_at advances), dbt compares
  the new updated_at value to the stored one.  When the timestamp changes dbt
  closes the previous row (dbt_valid_to = new updated_at) and inserts a fresh
  row, preserving the full history of each merchant's risk_tier over time.

  Standard dbt snapshot columns added automatically:
    dbt_scd_id       — surrogate key for each historical record
    dbt_updated_at   — timestamp when dbt last touched this row
    dbt_valid_from   — when this version became active
    dbt_valid_to     — when this version was superseded (NULL = current)
*/

SELECT
    merchant_id,
    snapshot_date,
    updated_at,
    avg_daily_volume_30d,
    volume_trend,
    avg_flagged_rate_30d,
    risk_tier,
    days_active_30d

FROM {{ ref('mart_merchant_health') }}

{% endsnapshot %}
