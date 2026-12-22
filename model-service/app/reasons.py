"""Plain-English labels for the features, so reason codes are readable by a human analyst."""

LABELS = {
    "TransactionAmt": "Transaction amount",
    "amt_log": "Transaction amount",
    "hour": "Hour of day",
    "day_of_week": "Day of week",
    "txn_last_1h": "Payments by this customer in the last hour",
    "txn_last_24h": "Payments by this customer in the last 24 hours",
    "secs_since_last": "Time since this customer's previous payment",
    "card_txn_so_far": "Number of earlier payments by this customer",
    "amt_vs_card_avg": "Amount compared with this customer's usual amount",
    "amt_zscore": "How unusual the amount is for this customer",
    "new_email": "Email domain never used by this customer before",
    "new_device": "Device never used by this customer before",
    "new_recipient_email": "Recipient email never used by this customer before",
    "n_emails_so_far": "Different email domains this customer used before",
    "n_devices_so_far": "Different devices this customer used before",
    "amt_cents": "Cents part of the amount (foreign-currency hint)",
    "card1_freq": "How common this card is",
    "addr1_freq": "How common this billing region is",
    "P_emaildomain_freq": "How common this email domain is",
    "DeviceInfo_freq": "How common this device is",
    "card_id_freq": "How often this customer appeared in training",
    "known_fraud_before": "Confirmed fraud on this customer (60+ days ago)",
    "known_txn_before": "This customer's history older than the label delay",
    "known_fraud_share": "Share of this customer's older payments that were fraud",
    "ProductCD": "Product type",
    "card4": "Card network",
    "card6": "Card type (debit/credit)",
    "P_emaildomain": "Purchaser email domain",
    "R_emaildomain": "Recipient email domain",
    "DeviceType": "Device type",
    "DeviceInfo": "Device model",
    "dist1": "Distance between billing and other address",
    "addr1": "Billing region",
    "addr2": "Billing country",
}


def label(feature: str) -> str:
    if feature in LABELS:
        return LABELS[feature]
    if feature[:1] == "C" and feature[1:].isdigit():
        return f"Linked-account count {feature} (anonymised)"
    if feature[:1] == "D" and feature[1:].split("_")[0].isdigit():
        return f"Time-gap feature {feature} (anonymised)"
    if feature[:1] == "M" and feature[1:].isdigit():
        return f"Match flag {feature} (anonymised)"
    return feature


def is_anonymous_v(feature: str) -> bool:
    """V1..V339 are hidden provider features: they help the score but are not shown as reasons."""
    return feature[:1] == "V" and feature[1:].isdigit()
