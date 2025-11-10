# Happiness Data Streaming and Analysis Project

This project performs a complete ETL and streaming pipeline using Python, Kafka, MySQL, and Power BI to analyze world happiness data from 2015–2019.

---

## 📘 Overview
- Standardizes and cleans happiness datasets from 2015 to 2019.
- Trains a **multiple linear regression model** to predict happiness scores.
- Streams each year’s dataset via **Kafka topics**.
- Consumes, predicts, and loads results into a **MySQL database**.
- Visualizes final data with **Power BI (dark theme dashboard).**

---

## 🧩 Project Structure
```
├── eda_happiness.ipynb        # Exploratory data analysis
├── train_model.py             # Model training and evaluation
├── producer.py                # Kafka producer
├── consumer.py                # Kafka consumer (with MySQL load)
├── main.py                    # Orchestration script
├── requirements.txt           # Dependencies
├── .env                       # Environment variables (DB credentials)
├── data/                      # Raw CSV files (2015–2019)
└── model.pkl                  # Trained regression model
```

---

## ⚙️ Installation
1. Clone the repository  
   ```bash
   git clone <repo_url>
   cd happiness-project
   ```
2. Create a virtual environment  
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # or .venv\Scripts\activate on Windows
   ```
3. Install dependencies  
   ```bash
   pip install -r requirements.txt
   ```

---

## 🔐 Environment Variables (.env)
```
MYSQL_HOST=localhost
MYSQL_PORT=3306
MYSQL_USER=root
MYSQL_PASSWORD=your_password
MYSQL_DATABASE=happiness_data
```

---

## 🚀 How to Run the Project

1. **Start MySQL Server**
   ```bash
   mysql -u root -p
   ```

2. **Start Kafka**
   ```bash
   zookeeper-server-start.bat config/zookeeper.properties
   kafka-server-start.bat config/server.properties
   ```

3. **Run the Main Pipeline**
   ```bash
   python main.py
   ```

4. **Verify Database**
   Check MySQL tables `fact_happiness` and `dim_country` for loaded data.

5. **Visualize in Power BI**
   Import from MySQL and apply the custom dark theme JSON file.

---

## 🧠 Key Results
- **R²:** 0.83  
- **MAE:** 0.35  
- **RMSE:** 0.43  
- Data successfully streamed and visualized in real-time dashboard.

---

## 🗽 Author
**Emilio Márquez Galllego**  
Universidad Autónoma de Occidente  
ETL Workshop 3 – 2025

