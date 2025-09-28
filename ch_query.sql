CREATE TABLE target_db.daily_sales_stats (
    date Date,
    total_orders UInt32,
    total_items_sold UInt32,
    total_revenue Double,
    total_cost Double,
    total_profit Double,
    average_order_value Double
) ENGINE = AggregatingMergeTree()
ORDER BY date;