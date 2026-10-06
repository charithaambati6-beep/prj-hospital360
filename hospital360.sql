CREATE TABLE department (
    department_id SERIAL PRIMARY KEY,
    department_name VARCHAR(100) NOT NULL UNIQUE
);
CREATE TABLE doctor (
    doctor_id SERIAL PRIMARY KEY,
    doctor_name VARCHAR(100) NOT NULL,
    specialization VARCHAR(100) NOT NULL,
    department_id INT NOT NULL,

    CONSTRAINT fk_doctor_department
    FOREIGN KEY (department_id)
    REFERENCES department(department_id)
);
CREATE TABLE patient (
    patient_id SERIAL PRIMARY KEY,
    patient_name VARCHAR(100) NOT NULL,
    age INT CHECK (age > 0 AND age <= 120),
    gender VARCHAR(10)
        CHECK (gender IN ('Male', 'Female', 'Other')),
    phone VARCHAR(15) UNIQUE NOT NULL,
    address VARCHAR(200)
);


CREATE TABLE appointment (
    appointment_id SERIAL PRIMARY KEY,
    patient_id INT NOT NULL,
    doctor_id INT NOT NULL,
    appointment_date DATE NOT NULL,
    appointment_time TIME NOT NULL,
    status VARCHAR(20) DEFAULT 'Scheduled',

    CONSTRAINT fk_appointment_patient
    FOREIGN KEY (patient_id)
    REFERENCES patient(patient_id),

    CONSTRAINT fk_appointment_doctor
    FOREIGN KEY (doctor_id)
    REFERENCES doctor(doctor_id),

    CONSTRAINT check_appointment_status
    CHECK (
        status IN ('Scheduled', 'Completed', 'Cancelled')
    )
);
CREATE TABLE billing (
    bill_id SERIAL PRIMARY KEY,
    patient_id INT NOT NULL,
    amount NUMERIC(10,2)
        CHECK (amount >= 0),
    payment_status VARCHAR(20)
        DEFAULT 'Pending',

    bill_date DATE NOT NULL
        DEFAULT CURRENT_DATE,

    CONSTRAINT fk_billing_patient
    FOREIGN KEY (patient_id)
    REFERENCES patient(patient_id),

    CONSTRAINT check_payment_status
    CHECK (
        payment_status IN ('Paid', 'Pending')
    )
);




INSERT INTO department
(department_name)
VALUES
('Cardiology'),
('Orthopedics'),
('General Medicine'),
('Pediatrics');
INSERT INTO doctor
(doctor_name, specialization, department_id)
VALUES
('Dr. Anu', 'Cardiologist', 1),
('Dr. Kumar', 'Orthopedic', 2),
('Dr. Ravi', 'General Physician', 3),
('Dr. Priya', 'Pediatrician', 4);

select * from doctor
INSERT INTO patient
(patient_name, age, gender, phone, address)
VALUES
('Ravi', 45, 'Male', '9000000001', 'Nellore'),
('Sita', 32, 'Female', '9000000002', 'Vijayawada'),
('Arjun', 60, 'Male', '9000000003', 'Guntur'),
('Priya', 25, 'Female', '9000000004', 'Nellore'),
('Kiran', 10, 'Male', '9000000005', 'Tirupati');

select * from patient 
INSERT INTO appointment
(patient_id, doctor_id, appointment_date,
 appointment_time, status)
VALUES
(1, 1, '2026-10-05', '10:00', 'Completed'),
(2, 2, '2026-10-05', '11:00', 'Scheduled'),
(3, 1, '2026-10-06', '12:00', 'Completed'),
(4, 3, '2026-10-06', '10:30', 'Scheduled'),
(5, 4, '2026-10-07', '09:30', 'Completed'),
(1, 3, '2026-10-08', '14:00', 'Scheduled');
select * from appointment 

INSERT INTO billing
(patient_id, amount, payment_status, bill_date)
VALUES
(1, 5000, 'Paid', '2026-10-05'),
(2, 3500, 'Pending', '2026-10-05'),
(3, 7500, 'Paid', '2026-10-06'),
(4, 2500, 'Paid', '2026-10-06'),
(5, 1500, 'Pending', '2026-10-07');
select * from billing
SELECT
	p.patient_id,
    p.patient_name,
	a.doctor_id,
    d.doctor_name,	
    d.specialization,
    a.appointment_date,
    a.appointment_time,
    a.status
FROM patient p
INNER JOIN appointment a
    ON p.patient_id = a.patient_id
INNER JOIN doctor d
    ON a.doctor_id = d.doctor_id;

SELECT
    p.patient_name,
    b.amount,
    RANK() OVER (
        ORDER BY b.amount DESC
    ) AS bill_rank
FROM patient p
JOIN billing b
    ON p.patient_id = b.patient_id;

WITH high_bills AS (
    SELECT
        patient_id,
        amount
    FROM billing
    WHERE amount > 3000
)
SELECT
    p.patient_name,
    h.amount
FROM patient p
JOIN high_bills h
    ON p.patient_id = h.patient_id;

EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM patient
WHERE patient_name = 'Ravi';

CREATE INDEX idx_appointment_patient
ON appointment(patient_id);
 EXPLAIN ANALYZE
SELECT *
FROM appointment
WHERE patient_id = 101;


EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM appointment
WHERE patient_id = 1
