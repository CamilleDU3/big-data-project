-- Drop the database if it exists
SELECT 'CREATE DATABASE mydb'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'mydb')\gexec

-- Connect to the newly created database
\c dung;

-- Create the worker table
CREATE TABLE worker (
    name VARCHAR(255),
    age INT
);

CREATE TABLE data (
    year VARCHAR(255),
    genre VARCHAR(255),
    disciplines VARCHAR(255),
    domaine VARCHAR(255),
    secteurDisciplinaire VARCHAR(255),
    partEmploisStables INTEGER,
    partEmploisTempsPlein INTEGER,
    salaireNetMensuelTempsPlein INTEGER,
    salaireNetMensuelNational INTEGER
);


-- Insert data into the worker table
INSERT INTO worker (name, age) VALUES ('Thibault', 9000);
INSERT INTO worker (name, age) VALUES ('Camille', 0);
