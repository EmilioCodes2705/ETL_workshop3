-- =====================================
--  BASE DE DATOS PARA STREAMING KAFKA
-- =====================================

USE happiness_data;

-- Tabla de países
CREATE TABLE dim_country (
    id_country INT AUTO_INCREMENT PRIMARY KEY,
    country_name VARCHAR(100) UNIQUE NOT NULL,
    region VARCHAR(100) NULL
);

-- Tabla de datos anuales originales
CREATE TABLE fact_happiness (
    id_happiness INT AUTO_INCREMENT PRIMARY KEY,
    id_country INT NOT NULL,
    year YEAR NOT NULL,
    happiness_score FLOAT,
    economy_gdp_per_capita FLOAT,
    social_support FLOAT,
    life_expectancy FLOAT,
    freedom FLOAT,
    corruption FLOAT,
    generosity FLOAT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (id_country) REFERENCES dim_country(id_country)
);

-- Crear índices (MySQL los ignorará si ya existen)
ALTER TABLE fact_happiness ADD INDEX idx_year (year);
ALTER TABLE fact_happiness ADD INDEX idx_country (id_country);

-- Tabla de predicciones
CREATE TABLE fact_predictions (
    id_prediction INT AUTO_INCREMENT PRIMARY KEY,
    id_happiness INT NOT NULL,
    predicted_score FLOAT,
    model_version VARCHAR(50) DEFAULT '1.0',
    prediction_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (id_happiness) REFERENCES fact_happiness(id_happiness)
);
