import dash
from dash import dcc, html
import plotly.express as px
import pandas as pd
import psycopg2

# Parametry połączenia do Postgresa
conn = psycopg2.connect(
    dbname="DWH",
    user="postgres",
    password="9731",  # <- Zostaw swoje hasło, nie udostępniaj go publicznie!
    host="localhost",
    port="5432"
)

# Pobieranie danych do dashboardów
# 1. Sprzedaż wg krajów (top 10)
q1 = """
SELECT k.kraj, SUM(f.wartosc) AS suma_sprzedazy
FROM dw.fct_sprzedaz f
JOIN dw.dim_klient k ON f.klient_id = k.id
GROUP BY k.kraj
ORDER BY suma_sprzedazy DESC
LIMIT 10;
"""

# 2. Top produkty (top 10 wg wartości sprzedaży)
q2 = """
SELECT p.nazwa, SUM(f.wartosc) AS suma_sprzedazy
FROM dw.fct_sprzedaz f
JOIN dw.dim_produkt p ON f.produkt_id = p.id
GROUP BY p.nazwa
ORDER BY suma_sprzedazy DESC
LIMIT 10;
"""

# 3. Sprzedaż miesięczna (pełny zakres)
q3 = """
SELECT d.data, SUM(f.wartosc) AS suma_sprzedazy
FROM dw.fct_sprzedaz f
JOIN dw.dim_data d ON f.data_id = d.id
GROUP BY d.data
ORDER BY d.data
"""

df_kraje = pd.read_sql(q1, conn)
df_produkty = pd.read_sql(q2, conn)
df_czas = pd.read_sql(q3, conn)
conn.close()

# Przygotowanie wykresu czasu (agregacja po miesiącach)
df_czas['data'] = pd.to_datetime(df_czas['data'])
df_czas['rok_miesiac'] = df_czas['data'].dt.to_period('M')
df_mies = (
    df_czas
    .groupby('rok_miesiac')['suma_sprzedazy']
    .sum()
    .reset_index()
)
df_mies['rok_miesiac'] = df_mies['rok_miesiac'].dt.to_timestamp()

# Wykresy
fig_kraje = px.bar(df_kraje, x="kraj", y="suma_sprzedazy", title="Top 10 krajów wg wartości sprzedaży")
fig_produkty = px.bar(df_produkty, x="nazwa", y="suma_sprzedazy", title="Top 10 produktów wg wartości sprzedaży")
fig_czas = px.line(
    df_mies,
    x='rok_miesiac',
    y='suma_sprzedazy',
    markers=True,
    title="Sprzedaż miesięczna (2010-2011)",
    labels={
        'rok_miesiac': 'Miesiąc',
        'suma_sprzedazy': 'Suma sprzedaży'
    }
)
fig_czas.update_layout(xaxis_tickformat='%Y-%m', xaxis_tickangle=-45)

# Layout Dash
app = dash.Dash(__name__)

app.layout = html.Div([
    html.H1("Raport sprzedaży – przykładowe dashboardy"),
    html.H2("Sprzedaż wg krajów"),
    dcc.Graph(figure=fig_kraje),
    html.H2("Top produkty"),
    dcc.Graph(figure=fig_produkty),
    html.H2("Sprzedaż w czasie"),
    dcc.Graph(figure=fig_czas)
])

if __name__ == "__main__":
    app.run(debug=True)
