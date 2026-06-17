-- Clienti
CREATE TABLE customers (
 customer_id VARCHAR2(50) PRIMARY KEY,
 customer_zip_code VARCHAR2(10),
 customer_city VARCHAR2(100),
 customer_state CHAR(2)
);
-- Ordini
CREATE TABLE orders (
 order_id VARCHAR2(50) PRIMARY KEY,
 customer_id VARCHAR2(50) REFERENCES customers(customer_id),
 order_status VARCHAR2(20),
 order_purchase_date TIMESTAMP,
 order_delivered_date TIMESTAMP,
 order_estimated_date TIMESTAMP
);

-- Prodotti
CREATE TABLE products (
 product_id VARCHAR2(50) PRIMARY KEY,
 category_name_en VARCHAR2(100),
 product_weight_g NUMBER(10,2),
 product_length_cm NUMBER(10,2));

-- Venditori
CREATE TABLE sellers (
 seller_id VARCHAR2(50) PRIMARY KEY,
 seller_zip_code VARCHAR2(10),
 seller_city VARCHAR2(100),
 seller_state CHAR(2)
);
-- Articoli ordine
CREATE TABLE order_items (
 order_id VARCHAR2(50) REFERENCES orders(order_id),
 item_seq NUMBER(3),
 product_id VARCHAR2(50) REFERENCES products(product_id),
 seller_id VARCHAR2(50) REFERENCES sellers(seller_id),
 price NUMBER(10,2),
 freight_value NUMBER(10,2),
 PRIMARY KEY (order_id, item_seq)
);

-- Pagamenti
CREATE TABLE order_payments (
 order_id VARCHAR2(50) REFERENCES orders(order_id),
 payment_seq NUMBER(3),
 payment_type VARCHAR2(20),
 installments NUMBER(3),
 payment_value NUMBER(10,2),
 PRIMARY KEY (order_id, payment_seq)
);
-- Recensioni
CREATE TABLE order_reviews (
 review_id VARCHAR2(50) PRIMARY KEY,
 order_id VARCHAR2(50) REFERENCES orders(order_id),
 review_score NUMBER(1),
 review_date TIMESTAMP
);

-- Aggiunta delle Foreign Key, non così da consegna ma a parer mio servivano
ALTER TABLE OLIST_ORDERS_DATASET
ADD CONSTRAINT FK_ORDERS_CUSTOMERS
FOREIGN KEY (CUSTOMER_ID)
REFERENCES OLIST_CUSTOMERS_DATASET(CUSTOMER_ID);


ALTER TABLE OLIST_ORDER_ITEMS_DATASET
ADD CONSTRAINT FK_ITEMS_ORDERS
FOREIGN KEY (ORDER_ID)
REFERENCES OLIST_ORDERS_DATASET(ORDER_ID);


ALTER TABLE OLIST_ORDER_ITEMS_DATASET
ADD CONSTRAINT FK_ITEMS_PRODUCTS
FOREIGN KEY (PRODUCT_ID)
REFERENCES OLIST_PRODUCTS_DATASET(PRODUCT_ID);


ALTER TABLE OLIST_ORDER_ITEMS_DATASET
ADD CONSTRAINT FK_ITEMS_SELLERS
FOREIGN KEY (SELLER_ID)
REFERENCES OLIST_SELLERS_DATASET(SELLER_ID);


ALTER TABLE OLIST_ORDER_PAYMENTS_DATASET
ADD CONSTRAINT FK_PAYMENTS_ORDERS
FOREIGN KEY (ORDER_ID)
REFERENCES OLIST_ORDERS_DATASET(ORDER_ID);


ALTER TABLE OLIST_ORDER_REVIEWS_DATASET
ADD CONSTRAINT FK_REVIEWS_ORDERS
FOREIGN KEY (ORDER_ID)
REFERENCES OLIST_ORDERS_DATASET(ORDER_ID);

