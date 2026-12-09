-- Fictional seed data, Jan–Mar 2026. Order 10 is cancelled on purpose.

INSERT INTO customers VALUES
(101, 'Ana Souza', 'south', '2025-11-02'),
(102, 'Bruno Lima', 'southeast', '2025-12-10'),
(103, 'Carla Mendes', 'south', '2026-01-05'),
(104, 'Diego Rocha', 'northeast', '2026-01-12'),
(105, 'Elena Prado', 'southeast', '2026-01-20'),
(106, 'Felipe Torres', 'midwest', '2026-02-01'),
(107, 'Gabriela Nunes', 'south', '2026-02-08'),
(108, 'Heitor Alves', 'north', '2026-02-15');

INSERT INTO products VALUES
(1, 'Keyboard', 'electronics', 49.90),
(2, 'Mouse', 'electronics', 25.00),
(3, 'Monitor', 'electronics', 199.00),
(4, 'Office Chair', 'furniture', 89.90),
(5, 'Notebook', 'stationery', 12.50),
(6, 'Desk Lamp', 'furniture', 34.90);

INSERT INTO orders VALUES
(1, 101, '2026-01-05', 'completed'),
(2, 102, '2026-01-06', 'completed'),
(3, 101, '2026-01-07', 'completed'),
(4, 103, '2026-01-08', 'completed'),
(5, 104, '2026-01-09', 'completed'),
(6, 102, '2026-01-12', 'completed'),
(7, 105, '2026-01-13', 'completed'),
(8, 101, '2026-01-15', 'completed'),
(9, 103, '2026-01-18', 'completed'),
(10, 106, '2026-01-20', 'cancelled'),
(11, 104, '2026-02-03', 'completed'),
(12, 102, '2026-02-10', 'completed'),
(13, 107, '2026-02-18', 'completed'),
(14, 108, '2026-02-27', 'completed'),
(15, 101, '2026-03-02', 'completed');

INSERT INTO order_items VALUES
(1, 1, 2, 49.90), (1, 2, 1, 25.00),
(2, 2, 1, 25.00),
(3, 3, 1, 199.00),
(4, 4, 1, 89.90),
(5, 5, 5, 12.50),
(6, 1, 1, 49.90),
(7, 6, 2, 34.90),
(8, 5, 10, 12.50),
(9, 3, 1, 199.00),
(10, 3, 1, 199.00),
(11, 4, 2, 89.90),
(12, 2, 3, 25.00),
(13, 1, 2, 49.90),
(14, 4, 1, 89.90),
(15, 1, 1, 49.90);
