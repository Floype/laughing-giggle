import polars as pl

def main():
    # --------- Загрузка данных ---------
    df = pl.read_parquet("transaction_fraud_data.parquet")
    rates = pl.read_parquet("historical_currency_exchange.parquet")

    df = df.with_columns(pl.col("timestamp").dt.date().alias("date_only"))
    rates = rates.rename({"date": "date_only"}).with_columns(pl.col("date_only").cast(pl.Date))

    # --------- преобразование данных ----
    currency_cols = [c for c in rates.columns if c != "date_only"]
    parts = []
    for c in currency_cols:
        part = (
            rates.select(["date_only", c])
                 .with_columns(pl.col(c).cast(pl.Float64).alias("rate"))
                 .with_columns(pl.lit(c).alias("currency"))
                 .select(["date_only", "currency", "rate"])
        )
        parts.append(part)
    rates_melted = pl.concat(parts, how="vertical").sort(["currency", "date_only"])
    left = df.sort(["currency", "date_only"])
    right = rates_melted
    joined = left.join_asof(
        right,
        left_on="date_only",
        right_on="date_only",
        by="currency",
        strategy="backward"
    )
    missing_mask = joined["rate"].is_null()
    if missing_mask.sum() > 0:
        left_missing = joined.filter(missing_mask).drop("rate")
        forward = (
            left_missing.sort(["currency", "date_only"])
                        .join_asof(
                            right,
                            left_on="date_only",
                            right_on="date_only",
                            by="currency",
                            strategy="forward"
                        )
                        .select(["transaction_id", "rate"])
        )
        joined = joined.join(forward, on="transaction_id", how="left", suffix="_fwd")
        joined = joined.with_columns(
            pl.when(pl.col("rate").is_null())
              .then(pl.col("rate_fwd"))
              .otherwise(pl.col("rate"))
              .alias("rate")
        ).drop("rate_fwd")

    df = joined
    df = df.with_columns(
        pl.when((pl.col("currency") == "USD") | (pl.col("rate") == 1))
          .then(pl.col("amount"))
          .otherwise(pl.col("amount") / pl.col("rate"))
          .alias("amount_usd")
    )
    try:
        df = df.with_columns(pl.col("city").fill_null("").str.replace_all(r"^\s+|\s+$", "").alias("city_norm"))
    except Exception:

        df = df.with_columns(pl.col("city").fill_null("").apply(lambda s: s.strip() if s is not None else "").alias("city_norm"))

    valid_city = (
        (pl.col("city_norm").is_not_null()) &
        (pl.col("city_norm") != "") &
        (~pl.col("city_norm").str.to_lowercase().str.contains("unknown"))
    )
    vendor_cat = pl.col("vendor_category").fill_null("").str.to_lowercase()
    vendor_name = pl.col("vendor").fill_null("").str.to_lowercase()
    vendor_type = pl.col("vendor_type").fill_null("").str.to_lowercase()

    strict_fast = vendor_cat.str.contains(r"fast[\s_\-]?food")
    broad_fast = vendor_cat.str.contains("fast") | vendor_cat.str.contains("food")
    keywords = ["burger","mcdonald","kfc","wendy","subway","taco","pizza","domino","kebab","shawarma"]
    kw_mask = pl.lit(False)
    for kw in keywords:
        kw_mask = kw_mask | vendor_name.str.contains(kw) | vendor_type.str.contains(kw)



    # 1
    top5 = (
        df.filter(pl.col("is_fraud") == True)
          .group_by("country")
          .agg(pl.count("transaction_id").alias("cnt"))
          .sort("cnt", descending=True)
          .head(5)
          .select("country")
          .to_series()
          .to_list()
    )
    print("1.", ",".join(top5))

    # 2
    share_fraud_high_risk = df.filter(pl.col("is_high_risk_vendor") == True).select(pl.col("is_fraud").mean()).item()
    print("2.", share_fraud_high_risk)

    #3
    df = df.with_columns(pl.col("timestamp").dt.truncate("1h").alias("hour"))
    tx_per_client_hour = df.group_by(["customer_id", "hour"]).agg(pl.count("transaction_id").alias("cnt")).select(pl.col("cnt").mean()).item()
    print("3.", tx_per_client_hour)

    # 4
    city_avg = (
        df.filter(pl.col("amount_usd").is_not_null())
          .filter(valid_city)
          .group_by("city_norm")
          .agg(pl.col("amount_usd").mean().alias("avg_amount_usd"))
          .sort("avg_amount_usd", descending=True)
    )
    city54 = city_avg.select("city_norm").to_series()[0] if city_avg.height > 0 else None
    print("4.", city54)

    # 5
    city55 = None
    if df.filter(strict_fast).filter(pl.col("amount_usd").is_not_null()).filter(valid_city).height > 0:
        city55 = (
            df.filter(strict_fast)
              .filter(pl.col("amount_usd").is_not_null())
              .filter(valid_city)
              .group_by("city_norm")
              .agg(pl.col("amount_usd").mean().alias("avg_check_usd"))
              .sort("avg_check_usd", descending=True)
              .select("city_norm")
              .to_series()[0]
        )
    elif df.filter(broad_fast).filter(pl.col("amount_usd").is_not_null()).filter(valid_city).height > 0:
        city55 = (
            df.filter(broad_fast)
              .filter(pl.col("amount_usd").is_not_null())
              .filter(valid_city)
              .group_by("city_norm")
              .agg(pl.col("amount_usd").mean().alias("avg_check_usd"))
              .sort("avg_check_usd", descending=True)
              .select("city_norm")
              .to_series()[0]
        )
    elif df.filter(kw_mask).filter(pl.col("amount_usd").is_not_null()).filter(valid_city).height > 0:
        city55 = (
            df.filter(kw_mask)
              .filter(pl.col("amount_usd").is_not_null())
              .filter(valid_city)
              .group_by("city_norm")
              .agg(pl.col("amount_usd").mean().alias("avg_check_usd"))
              .sort("avg_check_usd", descending=True)
              .select("city_norm")
              .to_series()[0]
        )
    print("5.", city55)

    # 6
    avg_non_fraud = df.filter(pl.col("is_fraud") == False).filter(pl.col("amount_usd").is_not_null()).select(pl.col("amount_usd").mean()).item()
    print("6.", avg_non_fraud)

    # 7
    non_fraud = df.filter((pl.col("is_fraud") == False) & pl.col("amount_usd").is_not_null())
    std_non_fraud_ddof1 = non_fraud.select(pl.col("amount_usd").std(ddof=1)).item() if non_fraud.height > 0 else None
    print("7.", std_non_fraud_ddof1)

    # 8
    avg_fraud = df.filter(pl.col("is_fraud") == True).filter(pl.col("amount_usd").is_not_null()).select(pl.col("amount_usd").mean()).item()
    print("8.", avg_fraud)

    # 9
    fraud = df.filter((pl.col("is_fraud") == True) & pl.col("amount_usd").is_not_null())
    std_fraud_ddof1 = fraud.select(pl.col("amount_usd").std(ddof=1)).item() if fraud.height > 0 else None
    print("9.", std_fraud_ddof1)

    # 10
    df = df.with_columns(pl.col("last_hour_activity").struct.field("unique_merchants").alias("unique_merchants"))
    medians = df.group_by("customer_id").agg(pl.col("unique_merchants").median().alias("median_unique_merchants"))
    q95 = medians.select(pl.col("median_unique_merchants").quantile(0.95, "nearest")).item()
    dangerous_clients_count = medians.filter(pl.col("median_unique_merchants") > q95).height
    print("10.", dangerous_clients_count)


if __name__ == "__main__":
    main()
