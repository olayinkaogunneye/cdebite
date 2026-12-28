import pyarrow as pa

COURIERS_SCHEMA = pa.schema([
    pa.field("courier_id", pa.string(), nullable=False),
    pa.field("full_name", pa.string(), nullable=False),
    pa.field("phone_number", pa.string()),
    pa.field("city", pa.string(), nullable=False),
    pa.field("vehicle_type", pa.string(), nullable=False),
    pa.field("created_at", pa.timestamp("us", tz="UTC"), nullable=False),
])

UTC_TIMESTAMP = pa.timestamp("us", tz="UTC")

MONEY = pa.decimal128(10, 2)

COORDINATE = pa.decimal128(9, 6)

USERS_SCHEMA = pa.schema([
    pa.field("user_id", pa.string(), nullable=False),
    pa.field("full_name", pa.string(), nullable=False),
    pa.field("email", pa.string(), nullable=False),
    pa.field("phone_number", pa.string()),
    pa.field("city", pa.string(), nullable=False),
    pa.field("signup_at", UTC_TIMESTAMP, nullable=False),
    pa.field("account_status", pa.string(), nullable=False),
    pa.field("updated_at", UTC_TIMESTAMP, nullable=False),
])

RESTAURANTS_SCHEMA = pa.schema([
    pa.field("restaurant_id", pa.string(), nullable=False),
    pa.field("restaurant_name", pa.string(), nullable=False),
    pa.field("cuisine_type", pa.string(), nullable=False),
    pa.field("city", pa.string(), nullable=False),
    pa.field("street_address", pa.string(), nullable=False),
    pa.field("latitude", COORDINATE),
    pa.field("longitude", COORDINATE),
    pa.field("avg_prep_time_mins", pa.int32()),
    pa.field("is_active", pa.bool_(), nullable=False),
    pa.field("created_at", UTC_TIMESTAMP, nullable=False),
    pa.field("updated_at", UTC_TIMESTAMP, nullable=False),
])

ORDERS_SCHEMA = pa.schema([
    pa.field("order_id", pa.string(), nullable=False),
    pa.field("user_id", pa.string(), nullable=False),
    pa.field("restaurant_id", pa.string(), nullable=False),
    pa.field("delivery_latitude", COORDINATE),
    pa.field("delivery_longitude", COORDINATE),
    pa.field("courier_id", pa.string()),
    pa.field("promo_code", pa.string()),
    pa.field("order_status", pa.string(), nullable=False),
    pa.field("subtotal_amount", MONEY, nullable=False),
    pa.field("delivery_fee", MONEY, nullable=False),
    pa.field("discount_amount", MONEY, nullable=False),
    pa.field("total_amount", MONEY, nullable=False),
    pa.field("placed_at", UTC_TIMESTAMP, nullable=False),
    pa.field("preparing_at", UTC_TIMESTAMP),
    pa.field("picked_up_at", UTC_TIMESTAMP),
    pa.field("delivered_at", UTC_TIMESTAMP),
    pa.field("cancelled_at", UTC_TIMESTAMP),
    pa.field("updated_at", UTC_TIMESTAMP, nullable=False),
])

ORDER_ITEMS_SCHEMA = pa.schema([
    pa.field("order_item_id", pa.string(), nullable=False),
    pa.field("order_id", pa.string(), nullable=False),
    pa.field("item_name", pa.string(), nullable=False),
    pa.field("item_category", pa.string()),
    pa.field("quantity", pa.int32(), nullable=False),
    pa.field("unit_price", MONEY, nullable=False),
    pa.field("line_total", MONEY, nullable=False),
    pa.field("created_at", UTC_TIMESTAMP, nullable=False),
])

PAYMENTS_SCHEMA = pa.schema([
    pa.field("payment_id", pa.string(), nullable=False),
    pa.field("order_id", pa.string(), nullable=False),
    pa.field("payment_method", pa.string(), nullable=False),
    pa.field("payment_status", pa.string(), nullable=False),
    pa.field("amount", MONEY, nullable=False),
    pa.field("currency", pa.string(), nullable=False),
    pa.field("provider_txn_ref", pa.string()),
    pa.field("attempt_number", pa.int32(), nullable=False),
    pa.field("created_at", UTC_TIMESTAMP, nullable=False),
    pa.field("updated_at", UTC_TIMESTAMP, nullable=False),
])

POSTGRES_SCHEMAS = {
    "users": USERS_SCHEMA,
    "restaurants": RESTAURANTS_SCHEMA,
    "couriers": COURIERS_SCHEMA,
    "orders": ORDERS_SCHEMA,
    "order_items": ORDER_ITEMS_SCHEMA,
    "payments": PAYMENTS_SCHEMA,
}

POSTGRES_UUID_COLUMNS = {
    "users": ("user_id",),
    "restaurants": ("restaurant_id",),
    "couriers": ("courier_id",),
    "orders": (
        "order_id",
        "user_id",
        "restaurant_id",
        "courier_id",
    ),
    "order_items": ("order_item_id", "order_id"),
    "payments": ("payment_id", "order_id"),
}
