import streamlit as st
import paho.mqtt.client as mqtt
import json
import time
import pandas as pd
from queue import Queue

# SUNTIKAN LIBRARY REFRESH HALUS ANTI-KEDIP
from streamlit_autorefresh import st_autorefresh

# =========================================================================
# 1. ANTRIAN PESAN ANTAR-THREAD (Thread-Safe Queue)
# =========================================================================
@st.cache_resource
def get_msg_queue():
    return Queue()

msg_queue = get_msg_queue()

# =========================================================================
# 2. KONFIGURASI SERVERSIDE BROKER CLOUD SECURE PAK RIDA
# =========================================================================
MQTT_BROKER   = "c06a31d1daa24624a3b0340899bf4fe3.s1.eu.hivemq.cloud"
MQTT_PORT     = 8883
MQTT_USER = st.secrets["MQTT_USER"]
MQTT_PASS = st.secrets["MQTT_PASS"]
MQTT_CLIENT_ID = f"ilham_frontend_hmi_online_{int(time.time())}"

TOPIC_PUB_MASTER_CMD  = "edufarm/flux/master/command"
TOPIC_PUB_MASTER_INT  = "edufarm/flux/master/interval"
TOPIC_PUB_MASTER_MODE = "edufarm/flux/master/mode"
TOPIC_PUB_BARO_INT    = "edufarm/flux/sensor/baro/interval"

TOPIC_PUB_CMD_VALVE   = "edufarm/flux/actuator/valve"
TOPIC_PUB_CMD_FAN     = "edufarm/flux/actuator/fan"

# =========================================================================
# INITIALIZE STREAMLIT INDEPENDENT STORAGE (SESSION STATE RAM)
# =========================================================================
if "co2" not in st.session_state: st.session_state["co2"] = 0.0
if "dcdt" not in st.session_state: st.session_state["dcdt"] = 0.0000
if "flux" not in st.session_state: st.session_state["flux"] = 0.000000
if "temp" not in st.session_state: st.session_state["temp"] = 25.0
if "baro" not in st.session_state: st.session_state["baro"] = 1013.25
if "status_valve" not in st.session_state: st.session_state["status_valve"] = "Unknown - Menunggu Data..."
if "status_fan" not in st.session_state: st.session_state["status_fan"] = "Unknown - Menunggu Data..."
if "sync_counter" not in st.session_state: st.session_state["sync_counter"] = 0
if "selected_mode" not in st.session_state: st.session_state["selected_mode"] = "AUTO"

# Buffer RAM Lokal untuk Grafik Tren Cepat tanpa InfluxDB Query
if "local_df" not in st.session_state:
    st.session_state["local_df"] = pd.DataFrame(columns=["Waktu", "CO2", "dCdt", "Temperature", "Baro"])

if "current_page" not in st.session_state: st.session_state["current_page"] = "Overview"

# =========================================================================
# 3. LOGIKA EVALUASI MULTI-LEVEL ALARM STATUS (HH, H, L, LL)
# =========================================================================
def evaluasi_status_temp(val):
    if val >= 40.0: return "🔴 HH : DANGER (Overheat)", "#E53E3E"
    elif val >= 35.0: return "🟡 H : WARNING (Panas)", "#DD6B20"
    elif val <= 15.0: return "🔴 LL : DANGER (Ekstrem Dingin)", "#E53E3E"
    elif val <= 20.0: return "🟡 L : WARNING (Dingin)", "#DD6B20"
    return "🟢 NORMAL", "#38A169"

def evaluasi_status_baro(val):
    if val >= 1020.0: return "🔴 HH : DANGER (Tekanan Tinggi)", "#E53E3E"
    elif val >= 950.0: return "🟡 H : WARNING (High Pressure)", "#DD6B20"
    elif val <= 850.0: return "🔴 LL : DANGER (Vakum Kritis)", "#E53E3E"
    elif val <= 900.0: return "🟡 L : WARNING (Vakum)", "#DD6B20"
    return "🟢 NORMAL", "#38A169"

# =========================================================================
# ENGINE CALLBACK PARSING DATA MQTT
# =========================================================================
def on_connect(client, userdata, flags, rc, properties=None):
    if rc == 0:
        client.subscribe("edufarm/flux/master/co2_realtime")
        client.subscribe("edufarm/flux/master/dcdt_realtime")
        client.subscribe("edufarm/flux/master/flux_result")
        client.subscribe("edufarm/flux/sensor/temperature")
        client.subscribe("edufarm/flux/sensor/baro")
        client.subscribe("edufarm/flux/valve/status")
        client.subscribe("edufarm/flux/fan/status")

def on_message(client, userdata, msg):
    try:
        payload_str = msg.payload.decode("utf-8")
        data = json.loads(payload_str)
        msg_queue.put((msg.topic, data))
    except Exception:
        pass

@st.cache_resource(show_spinner=False)
def start_mqtt_engine():
    mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=MQTT_CLIENT_ID, protocol=mqtt.MQTTv311)
    mqtt_client.username_pw_set(MQTT_USER, MQTT_PASS)
    mqtt_client.tls_set_context(mqtt.ssl.create_default_context())
    mqtt_client.tls_insecure_set(True)
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
    mqtt_client.loop_start()
    return mqtt_client

global_client = start_mqtt_engine()

# =========================================================================
# CONSUMER ENGINE: Bongkar antrean data ke memori lokal
# =========================================================================
has_new_data = False

while not msg_queue.empty():
    topic, data = msg_queue.get()
    nilai_data = data.get("data_kontrol", "0")
    berita = data.get("data_berita", "")
    status_msg = data.get("data_status", "OK")
    st.session_state["sync_counter"] += 1

    if topic == "edufarm/flux/master/co2_realtime":
        st.session_state["co2"] = float(nilai_data)
        has_new_data = True
    elif topic == "edufarm/flux/master/dcdt_realtime":
        st.session_state["dcdt"] = float(nilai_data)
        has_new_data = True
    elif topic == "edufarm/flux/master/flux_result":
        st.session_state["flux"] = float(nilai_data)
    elif topic == "edufarm/flux/sensor/temperature":
        st.session_state["temp"] = float(nilai_data)
        has_new_data = True
    elif topic == "edufarm/flux/sensor/baro":
        st.session_state["baro"] = float(nilai_data)
        has_new_data = True
    elif topic == "edufarm/flux/valve/status":
        st.session_state["status_valve"] = f"{status_msg} - {berita}"
    elif topic == "edufarm/flux/fan/status":
        st.session_state["status_fan"] = f"{status_msg} - {berita}"

if has_new_data:
    waktu_sekarang = time.strftime("%H:%M:%S")
    new_row = {
        "Waktu": waktu_sekarang, 
        "CO2": st.session_state["co2"], 
        "dCdt": st.session_state["dcdt"],
        "Temperature": st.session_state["temp"], 
        "Baro": st.session_state["baro"]
    }
    st.session_state["local_df"] = pd.concat([st.session_state["local_df"], pd.DataFrame([new_row])], ignore_index=True).tail(50)

# Styling CSS UI Dark Panel
st.set_page_config(page_title="HMI Closed Chamber Flux", layout="wide")
st.markdown("""
    <style>
    .sensor-card { background-color: #2D3748; padding: 22px; border-radius: 12px; color: white; margin-bottom: 12px; box-shadow: 0 4px 6px rgba(0,0,0,0.1); }
    .sensor-title { font-size: 13px; color: #A0AEC0; font-weight: 600; text-transform: uppercase; letter-spacing: 0.5px; }
    .sensor-value { font-size: 38px; font-weight: 700; color: #FFFFFF; }
    .status-badge { color: white; padding: 3px 10px; border-radius: 20px; font-size: 11px; font-weight: bold; float: right; }
    </style>
""", unsafe_allow_html=True)

# Navigation Menu
st.sidebar.title("🧭 HMI Navigation")
st.session_state["current_page"] = st.sidebar.radio("Go To:", ["Overview Indikator & Kontrol", "Analisis Grafik Tren Live"])

# EVALUASI ALARM UNTUK KARTU INDIKATOR
txt_t, col_t = evaluasi_status_temp(st.session_state["temp"])
txt_p, col_p = evaluasi_status_baro(st.session_state["baro"])

# -------------------------------------------------------------------------
# HALAMAN 1: OVERVIEW UTAMA & FRONTEND REKAYASA KONTROL
# -------------------------------------------------------------------------
if st.session_state["current_page"] == "Overview Indikator & Kontrol":
    st.markdown("### 🌾 EDUFARM IIOT INTERFACE")
    st.title("Closed Chamber Carbon Flux Dashboard")
    st.write(f"Sync Counter: {st.session_state['sync_counter']} | Last Refresh: {time.strftime('%H:%M:%S')}")
    st.markdown("---")
    
    # 🕹️ SECTION INTERVENSI REKAYASA KONTROL (OPEN-LOOP MODE SELECTOR)
    st.markdown("### 🕹️ Hardware System Operation Mode")
    
    mode_col1, mode_col2, mode_col3 = st.columns([2, 2, 2])
    
    with mode_col1:
        if st.button("🤖 SET HARDWARE TO AUTO", use_container_width=True, key="btn_force_auto"):
            st.session_state["selected_mode"] = "AUTO"
            global_client.publish(TOPIC_PUB_MASTER_MODE, "AUTO")
            st.toast("Sinyal Perintah AUTO Berhasil Ditembak!", icon="🤖")

    with mode_col2:
        if st.button("🎛️ SET HARDWARE TO MANUAL", use_container_width=True, key="btn_force_manual"):
            st.session_state["selected_mode"] = "MANUAL"
            global_client.publish(TOPIC_PUB_MASTER_MODE, "MANUAL")
            st.toast("Sinyal Perintah MANUAL Berhasil Ditembak!", icon="🎛️")

    with mode_col3:
        if st.button("🔄 RESET MASTER HARDWARE", key="global_hardware_reset", use_container_width=True, type="primary"):
            global_client.publish(TOPIC_PUB_MASTER_CMD, "RESET")
            st.toast("Sinyal Reboot Terkirim ke ESP32 Master!", icon="🔄")

    st.markdown(f"**Current Registered HMI State:** `{st.session_state['selected_mode']}`")
    st.markdown("<br>", unsafe_allow_html=True)

    # KONDISI TAMPILAN SECTION KONTROL BERDASARKAN MODE
    if st.session_state["selected_mode"] == "AUTO":
        st.markdown("""<div style='background-color:#2B6CB0; padding:12px; border-radius:8px; color:white; margin-bottom:15px;'>
        🤖 <b>Autonomous State Machine Active:</b> ESP32 Master memegang kendali penuh atas Valve, Vakum, dan Kipas secara otomatis berdasarkan ambang batas saturasi CO₂. Tombol reset dipindahkan ke panel utama atas.
        </div>""", unsafe_allow_html=True)
        
        c1, c2 = st.columns(2)
        with c1:
            st.markdown("**⚙️ Autonomous Regresi Interval:**")
            pilihan_int_master = st.selectbox("Ubah Detik Ritme Sampling CO2:", options=[1000, 2000, 5000, 10000], format_func=lambda x: f"{x/1000:.0f} Detik", key="sb_auto_int")
            if st.button("Kirim Interval ke Master", key="btn_auto_send_int", use_container_width=True):
                global_client.publish(TOPIC_PUB_MASTER_INT, str(pilihan_int_master))
                st.toast("Interval Sampling Diperbarui!", icon="⚙️")
        with c2:
            st.markdown("**🍃 Node Baro & Suhu Interval:**")
            pilihan_int_baro = st.selectbox("Ubah Delay Transmisi Baro/Suhu:", options=[2000, 5000, 10000], format_func=lambda x: f"{x/1000:.0f} Detik", key="sb_auto_baro")
            if st.button("Kirim Interval ke Node Baro", key="btn_auto_send_baro", use_container_width=True):
                global_client.publish(TOPIC_PUB_BARO_INT, str(pilihan_int_baro))
                st.toast("Ritme Node Baro Diperbarui!", icon="🍃")

    else:
        st.markdown("""<div style='background-color:#C53030; padding:12px; border-radius:8px; color:white; margin-bottom:15px;'>
        🎛️ <b>Manual Operator Override Active:</b> Pembatas saturasi otomatis & timeout 3 menit dinonaktifkan. Anda memiliki kendali penuh atas seluruh aktuator rekayasa.
        </div>""", unsafe_allow_html=True)
        
        mc1, mc2, mc3 = st.columns(3)
        with mc1:
            st.markdown("**🔒 Aktuator Katup & Vakum:**")
            # REVISI FIXED: Membungkus kembali payload manual menjadi string JSON utuh agar sesuai dengan deserialization bawaan ESP32 di kampus
            if st.button("🔽 TUTUP KATUP (Vakum OFF)", key="btn_m_close", use_container_width=True):
                payload = {
                    "label_lokasi": "Workshop",
                    "label_nama Modul": "Modul_Actuator_Valve_Vaccum",
                    "label_macAddr": "68:fe:71:87:47:c4",
                    "data_kontrol": "1",
                    "data_status": "OK",
                    "data_berita": "Override Tutup Manual"
                }
                global_client.publish(TOPIC_PUB_CMD_VALVE, json.dumps(payload))
                st.toast("Perintah Tutup Katup (JSON) Terkirim!", icon="🔒")
            if st.button("🔼 BUKA KATUP & FLUSH (Vakum ON)", key="btn_m_open", use_container_width=True):
                payload = {
                    "label_lokasi": "Workshop",
                    "label_nama Modul": "Modul_Actuator_Valve_Vaccum",
                    "label_macAddr": "68:fe:71:87:47:c4",
                    "data_kontrol": "0",
                    "data_status": "OK",
                    "data_berita": "Override Buka/Flush Manual"
                }
                global_client.publish(TOPIC_PUB_CMD_VALVE, json.dumps(payload))
                st.toast("Perintah Buka Katup & Vakum (JSON) Aktif Terkirim!", icon="💨")
        with mc2:
            st.markdown("**🌀 Kipas Sirkulasi PWM:**")
            pilihan_pwm = st.selectbox("Atur Kecepatan Putaran Kipas:", options=[0, 100, 200], format_func=lambda x: "Mati Total (PWM 0)" if x==0 else ("Kecepatan Rendah Homogen (PWM 100)" if x==100 else "Kecepatan Tinggi Flushing (PWM 200)"))
            if st.button("Kirim Sinyal PWM Kipas", key="btn_m_fan", use_container_width=True):
                payload = {
                    "label_lokasi": "Workshop",
                    "label_nama Modul": "Modul_Actuator_Fan",
                    "label_macAddr": "68:fe:71:13:1d:14",
                    "data_kontrol": str(pilihan_pwm),
                    "data_status": "OK",
                    "data_berita": "Override Kipas Manual"
                }
                global_client.publish(TOPIC_PUB_CMD_FAN, json.dumps(payload))
                st.toast(f"Kipas diset ke PWM {pilihan_pwm}!", icon="🌀")
        with mc3:
            st.markdown("**⚙️ Manual Sampling & Stop Execution:**")
            pilihan_int_man = st.selectbox("Atur Interval Detik Mengukur:", options=[1000, 2000, 5000, 10000], format_func=lambda x: f"{x/1000:.0f} Detik", key="sb_man_int")
            if st.button("Update Detik", key="btn_man_send_int", use_container_width=True):
                global_client.publish(TOPIC_PUB_MASTER_INT, str(pilihan_int_man))
                st.toast("Interval Manual Terkirim!", icon="⚙️")
            if st.button("🛑 STOP PENGUKURAN SIKLUS", key="btn_man_stop", use_container_width=True):
                global_client.publish(TOPIC_PUB_MASTER_CMD, "STOP")
                st.toast("Sinyal Stop Pengukuran Manual Terkirim!", icon="🛑")

    st.markdown("---")
    
    # 📊 RENDER METRIK KARTU INDIKATOR REAL-TIME
    col_m1, col_m2, col_m3, col_m4 = st.columns(4)
    with col_m1:
        st.markdown(f'<div class="sensor-card"><span class="status-badge" style="background-color:#2B6CB0;">Live</span><div class="sensor-title">CO2 Concentration</div><div class="sensor-value">{st.session_state["co2"]:.0f} <span style="font-size:16px;font-weight:normal;">PPM</span></div></div>', unsafe_allow_html=True)
    with col_m2:
        st.markdown(f'<div class="sensor-card"><span class="status-badge" style="background-color:#4A5568;">Live</span><div class="sensor-title">Gradient (dC/dt)</div><div class="sensor-value" style="color:#63B3ED;">{st.session_state["dcdt"]:.4f} <span style="font-size:16px;font-weight:normal;">ppm/s</span></div></div>', unsafe_allow_html=True)
    with col_m3:
        st.markdown(f'<div class="sensor-card"><span class="status-badge" style="background-color:{col_t};">{txt_t}</span><div class="sensor-title">Temperature</div><div class="sensor-value">{st.session_state["temp"]:.2f} <span style="font-size:16px;font-weight:normal;">°C</span></div></div>', unsafe_allow_html=True)
    with col_m4:
        st.markdown(f'<div class="sensor-card"><span class="status-badge" style="background-color:{col_p};">{txt_p}</span><div class="sensor-title">Barometric Pressure</div><div class="sensor-value">{st.session_state["baro"]:.2f} <span style="font-size:16px;font-weight:normal;">hPa</span></div></div>', unsafe_allow_html=True)

    st.markdown("---")
    col_f1, col_f2 = st.columns([2, 1])
    with col_f1:
        st.markdown(f'<div class="sensor-card" style="background-color: #1A202C; border: 1px solid #4A5568;"><span class="status-badge" style="background-color:#3182CE;">Calculated Output</span><div class="sensor-title" style="color:#CBD5E0;">Locked Carbon Flux Output Result</div><div class="sensor-value" style="color:#48BB78; font-size:42px;">{st.session_state["flux"]:.6f} <span style="font-size:18px; color:white; font-weight:normal;">mol/m².s</span></div></div>', unsafe_allow_html=True)
    with col_f2:
        st.markdown(f"""<div style='background-color: white; padding: 22px; border-radius: 12px; border: 1px solid #E2E8F0; color:black;'>
        <div style='font-size:11px; color:#718096; font-weight:bold;'>HMI PIPELINE ENVIRONMENT</div>
        <div style='font-size:42px; font-weight:bold; color:#3182CE;'>0.0<span style='font-size:18px; color:#718096;'> sec lag</span></div>
        <div style='font-size:12px; color:#4A5568;'>Visualisasi murni dijalankan via RAM Broker MQTT Jaringan Cloud Online.</div>
        </div>""", unsafe_allow_html=True)

    st.subheader("📋 Hardware Feedback Communications")
    col_st1, col_st2 = st.columns(2)
    with col_st1: st.info(f"**Katup & Sistem Vakum (Handshake):**\n{st.session_state['status_valve']}")
    with col_st2: st.success(f"**Kipas Sirkulasi PWM (Handshake):**\n{st.session_state['status_fan']}")

# -------------------------------------------------------------------------
# HALAMAN 2: HALAMAN GRAFIK TREN
# -------------------------------------------------------------------------
elif st.session_state["current_page"] == "Analisis Grafik Tren Live":
    st.title("📊 Real-Time Trend Analytics (RAM Pool)")
    st.write("Grafik di bawah ini memetakan 50 paket data pengujian terakhir secara live tanpa kedip.")
    st.markdown("---")
    
    df_active = st.session_state["local_df"]
    
    if not df_active.empty:
        col_g1, col_g2 = st.columns(2)
        with col_g1:
            st.markdown("**Kurva Akumulasi Gas CO₂ (PPM)**")
            st.line_chart(data=df_active, x="Waktu", y="CO2")
            st.markdown("**Kurva Perubahan Suhu Lingkungan (°C)**")
            st.line_chart(data=df_active, x="Waktu", y="Temperature")
        with col_g2:
            st.markdown("**Grafik Gradien Laju Perubahan Presisi Hardware ($dC/dt$)**")
            st.line_chart(data=df_active, x="Waktu", y="dCdt")
            st.markdown("**Kurva Fluktuasi Tekanan Udara Barometrik (hPa)**")
            st.line_chart(data=df_active, x="Waktu", y="Baro")
    else:
        st.info("Menunggu paket data pertama masuk dari broker MQTT...")

# REGULASI AUTO-REFRESH KICKER 1 DETIK
st_autorefresh(interval=1000, limit=10000, key="framer_counter_flux")
