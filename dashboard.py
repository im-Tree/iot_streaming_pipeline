import time
import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="IIoT Sensor Monitor", layout="wide")

# 数据库连接
DATABASE_URL = "postgresql://kafka_user:kafka_password@localhost:5432/iot_db"
engine = create_engine(DATABASE_URL)

st.title("🏭 Industrial IoT Real-Time Monitor")
st.markdown("Monitoring live sensor feeds with **Sequential Anomaly Detection**")

# 占位符
metrics_placeholder = st.empty()
chart_placeholder = st.empty()
alert_placeholder = st.empty()

def load_data():
    try:
        query = "SELECT * FROM sensor_data ORDER BY id DESC LIMIT 500"
        return pd.read_sql(query, engine)
    except:
        return pd.DataFrame()

while True:
    df = load_data()
    
    if not df.empty:
        # 1. Alert Section (Bonus Display)
        latest_anomalies = df[df['is_anomaly'] == True].head(1)
        if not latest_anomalies.empty:
            last_bad = latest_anomalies.iloc[0]
            alert_placeholder.error(f"🚨 CRITICAL WARNING: Anomaly detected on {last_bad['sensor_id']} at {last_bad['timestamp']}! Temp: {last_bad['temperature']}°C")
        else:
            alert_placeholder.success("✅ Systems Normal - No active anomalies detected.")

        # 2. KPIs
        avg_temp = df['temperature'].mean()
        max_temp = df['temperature'].max()
        anomaly_count = df['is_anomaly'].sum()

        with metrics_placeholder.container():
            c1, c2, c3 = st.columns(3)
            c1.metric("Avg Temperature", f"{avg_temp:.1f} °C")
            c2.metric("Max Temperature (Last 500)", f"{max_temp:.1f} °C")
            c3.metric("Anomalies Detected", int(anomaly_count), delta_color="inverse")

        # 3. Charts (Comparison of Raw vs Rolling Avg)
        with chart_placeholder.container():
            # 温度趋势图
            fig = px.line(df, x='timestamp', y=['temperature', 'rolling_avg_temp'], 
                          color='sensor_id', title="Real-Time Temperature & Moving Average")
            st.plotly_chart(fig, use_container_width=True)
            
            # 散点图显示异常点
            anomalies = df[df['is_anomaly'] == True]
            if not anomalies.empty:
                st.subheader("Detected Anomalies Log")
                st.dataframe(anomalies[['timestamp', 'sensor_id', 'temperature', 'rolling_avg_temp', 'vibration']])

    time.sleep(2)