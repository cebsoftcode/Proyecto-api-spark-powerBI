CREATE DATABASE videojuegos;
USE videojuegos;

CREATE TABLE log_cargas (
    id INT AUTO_INCREMENT PRIMARY KEY,
    origen VARCHAR(50),
    archivo VARCHAR(255),
    registros INT,
    fecha_inicio DATETIME,
    fecha_fin DATETIME,
    estado VARCHAR(50),
    detalle_error JSON
);

CREATE TABLE games (
    id INT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(255),
    description MEDIUMTEXT,
    release_date DATE,
    genres TEXT,
    platforms TEXT,
    rating DOUBLE,
    rating_top DOUBLE, 
    ratings JSON,
    reviews_count INT,
    source VARCHAR(50),
    fetch_date DATETIME,
    endpoint VARCHAR(100)
);

CREATE TABLE platforms (
    id INT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(100),
    description MEDIUMTEXT,
    games_count INT,
    games TEXT,
    company_name VARCHAR(100),
    online_support BOOLEAN,
    original_price DOUBLE,
    release_date DATE,
    date_last_update DATE,
    source VARCHAR(50),
	fetch_date DATETIME,
    endpoint VARCHAR(100)
);

CREATE TABLE pokemon (
    id INT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(100) ,
    num INT ,
    types TEXT,
    gender_m FLOAT ,
    gender_f FLOAT ,
    hp INT ,
    atk INT,
    def INT,
    spa INT,
    spd INT,
    spe INT,
    abilities_0 VARCHAR(50),
    abilities_h VARCHAR(50),
    height_m FLOAT ,
    weight_kg FLOAT,
    color VARCHAR(50) ,
    prevo VARCHAR(100),
    evo_level INT,
    evos TEXT,
    egg_groups TEXT ,
    tier VARCHAR(10),
    foto VARCHAR(100),
    source VARCHAR(50),
    fetch_date DATETIME,
    endpoint VARCHAR(100),
    UNIQUE(num, name)
);