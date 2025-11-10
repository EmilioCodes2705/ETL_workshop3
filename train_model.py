################################################################################
# Entrenamiento del modelo global (batch)
################################################################################

import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.linear_model import LinearRegression
from sklearn.metrics import r2_score, mean_absolute_error, mean_squared_error
import joblib
import numpy as np
from sklearn.impute import SimpleImputer
import glob

# Leer todos los archivos sin alterar estructura original
files = glob.glob("data/*.csv")
frames = []

for f in files:
    try:
        df = pd.read_csv(f, sep=",", quotechar='"', engine="python", encoding="utf-8")
    except Exception as e:
        print(f"⚠️ Error leyendo {f}: {e}")
        continue

    # Limpieza de encabezados
    df.columns = df.columns.str.strip().str.replace('"', '').str.lower()
    
    # Mapeo de nombres de columnas para consistencia entre años
    column_mapping = {
        # GDP mappings
        'gdp per capita': 'economy_gdp_per_capita',
        'economy (gdp per capita)': 'economy_gdp_per_capita',
        'economy..gdp.per.capita.': 'economy_gdp_per_capita',
        
        # Social support mappings
        'social support': 'social_support',
        'family': 'social_support',
        
        # Life expectancy mappings
        'healthy life expectancy': 'life_expectancy',
        'health (life expectancy)': 'life_expectancy',
        'health..life.expectancy.': 'life_expectancy',
        
        # Freedom mappings
        'freedom to make life choices': 'freedom',
        'freedom': 'freedom',
        
        # Corruption mappings
        'perceptions of corruption': 'corruption',
        'trust (government corruption)': 'corruption',
        'trust..government.corruption.': 'corruption',
        
        # Generosity (consistent across years)
        'generosity': 'generosity',
        
        # Happiness score mappings
        'happiness score': 'happiness_score',
        'happiness.score': 'happiness_score',
        'score': 'happiness_score'
    }
    
    # Renombrar columnas según el mapeo
    df.columns = [column_mapping.get(col, col) for col in df.columns]

    # Intentar convertir columnas numéricas (sin usar errors='ignore')
    for col in df.columns:
        try:
            df[col] = pd.to_numeric(df[col], errors='coerce')  # Convert errors to NaN
        except Exception:
            pass
    
    # Fill missing values (NaN) with mean of the column
    numeric_cols = df.select_dtypes(include=[np.float64, np.int64]).columns
    df[numeric_cols] = df[numeric_cols].fillna(df[numeric_cols].mean())
    
    frames.append(df)

# Concatenar para entrenamiento
data = pd.concat(frames, ignore_index=True)

# Seleccionar columnas comunes (features y target)
common_features = [
    "economy_gdp_per_capita",
    "social_support",
    "life_expectancy",
    "freedom",
    "corruption",
    "generosity",
]
target = "happiness_score"

available_features = [c for c in common_features if c in data.columns]
if target not in data.columns:
    raise ValueError("No se encontró la columna objetivo 'happiness.score'")

df = data[available_features + [target]].dropna()

X = df[available_features]
y = df[target]

# Entrenar modelo global
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.3, random_state=42)
model = LinearRegression().fit(X_train, y_train)

# Evaluación
y_pred = model.predict(X_test)
print("R²:", r2_score(y_test, y_pred))
print("MAE:", mean_absolute_error(y_test, y_pred))

# Calcular RMSE manualmente (compatible con todas las versiones)
rmse = np.sqrt(mean_squared_error(y_test, y_pred))
print("RMSE:", rmse)

# Guardar modelo
joblib.dump(model, "model.pkl")
print("[OK] Modelo entrenado y guardado como model.pkl")
