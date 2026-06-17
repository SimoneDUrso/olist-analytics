-- Vista 1: Vendite per categoria e mese
CREATE OR REPLACE VIEW vw_sales_by_category AS
SELECT
    p.product_category_name AS category_name,
    TRUNC(o.order_purchase_timestamp, 'MM') AS month,
    COUNT(DISTINCT o.order_id) AS num_orders,
    SUM(oi.price) AS total_revenue,
    AVG(oi.price) AS avg_order_value
FROM OLIST_ORDERS_DATASET o
JOIN OLIST_ORDER_ITEMS_DATASET oi
    ON o.order_id = oi.order_id
JOIN OLIST_PRODUCTS_DATASET p
    ON oi.product_id = p.product_id
WHERE o.order_status = 'delivered'
GROUP BY
    p.product_category_name,
    TRUNC(o.order_purchase_timestamp, 'MM');

-- Vista 2: Performance corrieri (tempi di consegna)
CREATE OR REPLACE VIEW vw_delivery_performance AS
SELECT
    s.seller_state,
    c.customer_state,
    COUNT(*) AS num_deliveries,
    ROUND(
        AVG(
            CAST(o.order_delivered_customer_date AS DATE) -
            CAST(o.order_purchase_timestamp AS DATE)
        ),
        1
    ) AS avg_delivery_days,
    ROUND(
        AVG(
            CAST(o.order_estimated_delivery_date AS DATE) -
            CAST(o.order_delivered_customer_date AS DATE)
        ),
        1
    ) AS avg_delta_vs_estimate
FROM OLIST_ORDERS_DATASET o
JOIN OLIST_ORDER_ITEMS_DATASET oi
    ON o.order_id = oi.order_id
JOIN OLIST_SELLERS_DATASET s
    ON oi.seller_id = s.seller_id
JOIN OLIST_CUSTOMERS_DATASET c
    ON o.customer_id = c.customer_id
WHERE o.order_delivered_customer_date IS NOT NULL
GROUP BY
    s.seller_state,
    c.customer_state;

-- Vista 3: Distribuzione clienti per stato
CREATE OR REPLACE VIEW vw_customer_geo AS
SELECT
    c.customer_state,
    TRUNC(o.order_purchase_timestamp, 'MM') AS month,
    COUNT(DISTINCT c.customer_id) AS num_customers,
    SUM(op.payment_value) AS total_spent,
    ROUND(AVG(r.review_score), 2) AS avg_review
FROM OLIST_CUSTOMERS_DATASET c
JOIN OLIST_ORDERS_DATASET o
    ON c.customer_id = o.customer_id
JOIN OLIST_ORDER_PAYMENTS_DATASET op
    ON o.order_id = op.order_id
LEFT JOIN OLIST_ORDER_REVIEWS_DATASET r
    ON o.order_id = r.order_id
GROUP BY
    c.customer_state,
    TRUNC(o.order_purchase_timestamp, 'MM');