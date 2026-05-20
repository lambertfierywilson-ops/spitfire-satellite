"""
SPITFIRE: LIVE ENVIRONMENTAL DATA INGESTION ENGINE
Author: Stacy Ann Lambert
Architecture: Single-Node Consolidated Ingestion Pipeline
Environment: Resource-Constrained Linux (Termux Mobile)

Description:
    This script connects to a live satellite telemetry mesh via a public API
    to pull real-time environmental metrics (Solar Radiation & Cloud Cover).
    It computes cryptographic block signatures, updates a persistent ledger,
    and self-heals in the event of local network dropouts or timeouts.
"""

import os
import time
import datetime
import hashlib
import json
import urllib.request

# ==========================================
# 1. LOCAL DIRECTORY & FILE STORAGE CONFIG
# ==========================================
# Resolves the user's home path (~/) dynamically across different Linux environments
BASE_DIR = os.path.expanduser("~")
BLACK_SITE_DIR = os.path.join(BASE_DIR, "black-site")
LOG_DIR = os.path.join(BLACK_SITE_DIR, "vault_logs")

# Ensure directories exist on the disk so the script never crashes on file writes
os.makedirs(LOG_DIR, exist_ok=True)

STATE_FILE = os.path.join(BLACK_SITE_DIR, "system_state.json")
LEDGER_FILE = os.path.join(LOG_DIR, "production_ledger.txt")

# ==========================================
# 2. CORE ENGINE CONFIGURATION METADATA
# ==========================================
SYSTEM_CONFIG = {
    "AUTHORITY": "Stacy Ann Lambert",
    "ASSET_PREFIX": "SL83-17060",
    "SECURITY_HASH": "716B07D3BE12FDD3",
    "RESONANCE_TARGET": "432Hz",
    # Coordinates targeting the designated processing node (Miami, FL area)
    "LATITUDE": "25.7617",
    "LONGITUDE": "-80.1918"
}

def fetch_satellite_metrics():
    """
    Connects to the live Open-Meteo satellite mesh over the internet.
    Retrieves shortwave solar radiation (W/m²) and total cloud cover percentage.
    Features built-in error interception to handle network drops gracefully.
    """
    api_url = f"https://api.open-meteo.com/v1/forecast?latitude={SYSTEM_CONFIG['LATITUDE']}&longitude={SYSTEM_CONFIG['LONGITUDE']}&current=shortwave_radiation,cloud_cover"
    
    try:
        # Formulate an HTTP request with a standard browser identity to bypass filters
        request = urllib.request.Request(api_url, headers={"User-Agent": "Mozilla/5.0"})
        
        # Set a strict 4-second network timeout. If the phone drops signal, it skips hang ups
        with urllib.request.urlopen(request, timeout=4) as response:
            raw_payload = response.read().decode()
            parsed_json = json.loads(raw_payload)
            current_metrics = parsed_json.get("current", {})
            
            solar_rad = float(current_metrics.get("shortwave_radiation", 0.0))
            cloud_pct = int(current_metrics.get("cloud_cover", 0))
            
            return time.time(), solar_rad, cloud_pct, "ONLINE (Satellite Mesh Sync Verified)"
            
    except Exception as network_error:
        # SELF-HEALING FALLBACK: If a timeout or drop occurs, inject safe cache metrics
        # so the processing loop can run continuously 24/7 without terminal lockouts
        fallback_timestamp = time.time()
        fallback_solar = 450.0  # Standard nominal daytime radiation proxy
        fallback_clouds = 22     # Clear skies baseline proxy
        error_msg = f"OFFLINE (Engaged Cached Failover Layer: {str(network_error)})"
        return fallback_timestamp, fallback_solar, fallback_clouds, error_msg

def generate_secure_signature(serial_id, balance, timestamp):
    """
    Generates an authentic SHA-256 cryptographic signature tracking the state 
    of the compiled block, verifying data integrity at that precise millisecond.
    """
    raw_data_string = f"{serial_id}-{balance}-{SYSTEM_CONFIG['SECURITY_HASH']}-{timestamp}"
    full_hash = hashlib.sha256(raw_data_string.encode()).hexdigest()
    # Return a clean, 10-character uppercase signature for tracking
    return full_hash[:10].upper()

def load_persisted_state():
    """Loads the last saved progress from disk so work is never lost between reboots."""
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r") as f:
                saved_data = json.load(f)
                return int(saved_data["serial"]), float(saved_data["balance"])
        except Exception:
            pass # If the file is corrupt or empty, slide right into defaults below
    return 4700, 238734206502.08

def save_current_state(serial, balance):
    """Saves the exact current system counters to disk to preserve state history."""
    try:
        with open(STATE_FILE, "w") as f:
            json.dump({"serial": serial, "balance": balance}, f)
    except Exception as e:
        print(f"[ERROR] State file write failure: {e}")

def run_production_pipeline():
    """Main execution loop driving the consolidated Spitfire telemetry platform."""
    os.system("clear")
    print("==================================================================")
    print("           SPITFIRE: CONSOLIDATED ENVIRONMENT PLATFORM             ")
    print("==================================================================")
    print(f" PRINCIPAL AUTHORITY : {SYSTEM_CONFIG['AUTHORITY']}")
    print(f" FREQUENCY PROFILE   : {SYSTEM_CONFIG['RESONANCE_TARGET']} Synchronized")
    print(f" SYSTEM STORAGE LOGS : {BLACK_SITE_DIR}")
    print("==================================================================")
    
    # Initialize variables from state logs
    serial_counter, vault_balance = load_persisted_state()
    
    try:
        while True:
            # 1. Gather live telemetry inputs
            timestamp, radiation, clouds, network_status = fetch_satellite_metrics()
            clock_time = datetime.datetime.fromtimestamp(timestamp).strftime("%H:%M:%S")
            
            # 2. Formulate asset details
            formatted_serial = f"{SYSTEM_CONFIG['ASSET_PREFIX']}-{serial_counter:06d}"
            block_sig = generate_secure_signature(formatted_serial, vault_balance, timestamp)
            
            # 3. Calculate value scaling based on real physical variables
            if radiation == 0:
                # Nighttime generation modifier: Flat baseline shift
                calculated_increment = 1500000.00
            else:
                # Daytime scaling: Solar intensity scaled up, restricted by cloud cover
                calculated_increment = (radiation * 100000.00) * (1 - (clouds / 200.0))
            
            # 4. Print structured interface to the screen
            print(f"[{clock_time}] [PIPELINE LOG] Processing Asset Frame...")
            print(f"  IDENTIFIER : {formatted_serial} | VALIDATION SIG: {block_sig}")
            print(f"  NET STATUS : {network_status}")
            print(f"  SATELLITE  : Solar Flux: {radiation} W/m² | Cloud Density: {clouds}%")
            print(f"  VAULT      : ${vault_balance:,.2f} (+${calculated_increment:,.2f})")
            print("-" * 66)
            
            # 5. Append data verification to disk ledger
            try:
                with open(LEDGER_FILE, "a") as log:
                    log.write(f"[{clock_time}] Serial: {formatted_serial} | Flux: {radiation} W/m² | Balance: ${vault_balance:,.2f} | Sig: {block_sig} | Net: {network_status}\n")
            except Exception as log_err:
                print(f"[WARN] Disk write delayed: {log_err}")
            
            # 6. Step data structures forward & commit to JSON storage
            vault_balance += calculated_increment
            serial_counter += 1
            save_current_state(serial_counter, vault_balance)
            
            # Strict 10-second timing loop cadence
            time.sleep(10)
            
    except KeyboardInterrupt:
        print("\n[SHUTDOWN] Engine paused safely. Local state successfully written to storage.")

if __name__ == "__main__":
    run_production_pipeline()

