CREATE TABLE mohit (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100),
    email VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE mohitorders (
    order_id SERIAL PRIMARY KEY,
    user_id INT,
    product_name VARCHAR(100),
    amount NUMERIC(10,2),
    order_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (user_id) REFERENCES mohit(id)
);


INSERT INTO mohit (name, email) VALUES
('Alice', 'alice@example.com'),
('Bob', 'bob@example.com');

INSERT INTO mohitorders (user_id, product_name, amount) VALUES
(1, 'Laptop', 75000.00),
(1, 'Mouse', 1500.50),
(2, 'Keyboard', 3000.00);
