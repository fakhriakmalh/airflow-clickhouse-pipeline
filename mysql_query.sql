-- docker exec -it abe03756b03d mysql -uroot -p

GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'testadmin'@'%';
FLUSH PRIVILEGES;

-- CREATE USER 'testadmin'@'%' IDENTIFIED BY 'admin01!';

-- GRANT ALL PRIVILEGES ON mydb.* TO 'testadmin'@'%';
-- FLUSH PRIVILEGES;


-- Create the 'products' table
CREATE TABLE products (
    id INT PRIMARY KEY AUTO_INCREMENT,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    price DECIMAL(10, 2) NOT NULL,
    cost_price  DECIMAL(10, 2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Create the 'orders' table
CREATE TABLE orders (
    id INT PRIMARY KEY AUTO_INCREMENT,
    customer_name VARCHAR(255) NOT NULL,
    status ENUM('pending', 'completed', 'canceled') DEFAULT 'pending',
    total_amount DECIMAL(10, 2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Create the 'order_items' table with a foreign key to 'orders' and 'products'
CREATE TABLE order_items (
    id INT PRIMARY KEY AUTO_INCREMENT,
    order_id INT NOT NULL,
    product_id INT NOT NULL,
    quantity INT NOT NULL DEFAULT 1,
    price DECIMAL(10, 2) NOT NULL,
    cost_price  DECIMAL(10, 2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    FOREIGN KEY (order_id) REFERENCES orders(id) ON DELETE CASCADE,
    FOREIGN KEY (product_id) REFERENCES products(id) ON DELETE RESTRICT
);


-- Sample data insertion
-- products initial input
INSERT INTO
    products (name, description, price, cost_price)
VALUES
    ('Product A', 'Description of product A', 29.99, 20.0),
    ('Product B', 'Description of product B', 19.99, 15.0),
    ('Product C', 'Description of product C', 9.99, 5.0)
    ('Product D', 'Description of product D', 31.99, 22.0),
    ('Product E', 'Description of product E', 18.99, 17.0);


-- orders initial input
INSERT INTO
    orders (customer_name, status, total_amount)
VALUES
    ('John Doe', 'completed', 59.98),
    ('Jane Smith', 'pending', 29.99)
    ('Ronaldo', 'completed', 199.98),
    ('Hidayat', 'pending', 39.99);




-- order_items initial input
INSERT INTO
    order_items (order_id, product_id, quantity, price, cost_price)
VALUES
    (1, 1, 1, 29.99, 20.0),
    (1, 2, 1, 19.99, 15.0),
    (2, 3, 1, 9.99, 5.0)
    (2, 2, 1, 29.99, 20.0),
    (3, 4, 1, 49.99, 15.0);



