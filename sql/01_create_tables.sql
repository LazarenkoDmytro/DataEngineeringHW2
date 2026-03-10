CREATE TABLE IF NOT EXISTS employees (
    id        INT PRIMARY KEY AUTO_INCREMENT,
    full_name VARCHAR(100) NOT NULL,
    team      VARCHAR(50)  NOT NULL,
    role      VARCHAR(50)  NOT NULL,
    hire_date DATE         NOT NULL
);

CREATE TABLE IF NOT EXISTS calls (
    id          INT PRIMARY KEY AUTO_INCREMENT,
    employee_id INT          NOT NULL,
    call_time   DATETIME     NOT NULL,
    phone       VARCHAR(20)  NOT NULL,
    direction   ENUM('inbound', 'outbound') NOT NULL,
    status      ENUM('completed', 'missed', 'dropped', 'voicemail') NOT NULL,
    FOREIGN KEY (employee_id) REFERENCES employees(id)
);

CREATE INDEX idx_calls_call_time ON calls(call_time);
