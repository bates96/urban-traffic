import os
import pandas as pd
import plotly.express as px
from dash import Dash, html, dcc, Input, Output
from influxdb_client import InfluxDBClient

INFLUX_TOKEN = os.getenv("INFLUX_TOKEN")
INFLUX_ORG   = os.getenv("INFLUX_ORG")
INFLUX_BUCKET= os.getenv("INFLUX_BUCKET")

client = InfluxDBClient(url="http://influxdb:8086", token=INFLUX_TOKEN, org=INFLUX_ORG)
app = Dash(__name__)

app.layout = html.Div(style={'backgroundColor': '#111', 'color': '#fff', 'padding': '20px', 'fontFamily': 'sans-serif'}, children=[
    html.H1("Análisis del tráfico urbano en tiempo real", style={'textAlign': 'center', 'color': '#00d4ff'}),
    dcc.Graph(id="live-graph"),
    dcc.Interval(id='timer', interval=4000, n_intervals=0)
])

@app.callback(Output('live-graph', 'figure'), Input('timer', 'n_intervals'))
def update(n):
    # Query de Flux usando comillas normales de una sola línea para evitar errores de saltos de página
    query = f'from(bucket:"{INFLUX_BUCKET}") |> range(start: -10m) |> filter(fn: (r) => r._measurement == "traffic") |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")'
    try:
        df = client.query_api().query_data_frame(query)
        if df.empty:
            return px.scatter(title="Esperando flujo de datos desde Kafka / InfluxDB...", template="plotly_dark")
        
        # Al usar pivot, 'speed' ya es una columna directa del DataFrame
        fig = px.line(df, x="_time", y="speed", color="sensor_id", 
                      title="Velocidad Promedio por Sensor (km/h)", template="plotly_dark")
        
        fig.update_layout(xaxis_title="Tiempo", yaxis_title="km/h")
        return fig
    except Exception as e:
        return px.scatter(title=f"Buscando conexión con la base de datos... ({e})", template="plotly_dark")

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050)
