-- Дополнительные изменения, которые выполняются ПОСЛЕ запуска Debezium.
-- Они нужны, чтобы увидеть в Kafka потоковые события INSERT, UPDATE и DELETE.

-- 1. INSERT: новый пользователь и его заказ.
INSERT INTO users (name, email) VALUES ('Eva Green', 'eva@example.com');

INSERT INTO orders (user_id, product_name, quantity)
SELECT id, 'Product F', 2
FROM users
WHERE email = 'eva@example.com';

-- 2. UPDATE: меняем email пользователя и количество товара в заказе.
UPDATE users
SET email = 'john.new@example.com'
WHERE id = 1;

UPDATE orders
SET quantity = 3
WHERE product_name = 'Product A';

-- 3. DELETE: сначала удаляем заказ (ссылается на пользователя), затем пользователя.
DELETE FROM orders
WHERE product_name = 'Product F';

DELETE FROM users
WHERE email = 'eva@example.com';
