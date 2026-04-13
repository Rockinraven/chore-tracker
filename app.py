import sqlite3
import os
import time
import re
import json
import threading
from datetime import date
from flask import Flask, jsonify, request, render_template

try:
    import paho.mqtt.client as mqtt
    MQTT_AVAILABLE = True
except ImportError:
    MQTT_AVAILABLE = False
    print("Warning: paho-mqtt not installed. MQTT disabled.")

app = Flask(__name__)
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'chore.db')

# ── MQTT Configuration ────────────────────────────────────────────────────────
MQTT_HOST = "10.0.0.237"
MQTT_PORT = 1883
MQTT_REFRESH_INTERVAL = 3600  # seconds between periodic status publishes

_mqtt_client = None


# ── Database ──────────────────────────────────────────────────────────────────

def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db():
    conn = get_db()
    conn.execute('''
        CREATE TABLE IF NOT EXISTS items (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            name          TEXT NOT NULL UNIQUE,
            interval_days INTEGER NOT NULL DEFAULT 30,
            critical_days INTEGER NOT NULL DEFAULT 60,
            last_changed  TEXT,
            notes         TEXT
        )
    ''')
    conn.execute('''
        CREATE TABLE IF NOT EXISTS history (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            item_id      INTEGER NOT NULL REFERENCES items(id) ON DELETE CASCADE,
            changed_date TEXT NOT NULL,
            note         TEXT,
            recorded_at  INTEGER NOT NULL
        )
    ''')
    # Future migrations go here (try/except sqlite3.OperationalError pattern):
    # try:
    #     conn.execute("ALTER TABLE items ADD COLUMN interval_hours INTEGER")
    # except sqlite3.OperationalError:
    #     pass  # column already exists
    conn.commit()
    conn.close()


# ── Urgency Logic ─────────────────────────────────────────────────────────────

def slugify(name):
    s = name.lower().strip().replace(' ', '-')
    s = re.sub(r'[^a-z0-9\-]', '', s)
    s = re.sub(r'-+', '-', s)
    return s.strip('-')


def compute_urgency(item):
    """Return urgency fields computed from today's date. Never mutates item."""
    today = date.today()
    last_changed = item['last_changed']
    interval_days = item['interval_days']
    critical_days = item['critical_days']

    if last_changed is None:
        return {
            'days_since_changed': None,
            'days_until_due': None,
            'urgency_ratio': None,
            'state': 'critical',
        }

    last_dt = date.fromisoformat(last_changed)
    days_since = (today - last_dt).days
    ratio = days_since / interval_days if interval_days > 0 else float('inf')

    if days_since > critical_days or ratio > 1.25:
        state = 'critical'
    elif ratio >= 1.0:
        state = 'overdue'
    elif ratio >= 0.75:
        state = 'soon'
    else:
        state = 'ok'

    return {
        'days_since_changed': days_since,
        'days_until_due': interval_days - days_since,
        'urgency_ratio': round(ratio, 4),
        'state': state,
    }


def item_to_dict(item):
    d = dict(item)
    d.update(compute_urgency(item))
    return d


# ── MQTT ──────────────────────────────────────────────────────────────────────

def _on_connect(client, userdata, flags, rc):
    print(f"MQTT: connected (rc={rc})")


def _on_disconnect(client, userdata, rc):
    print(f"MQTT: disconnected (rc={rc})")


def setup_mqtt():
    global _mqtt_client
    if not MQTT_AVAILABLE:
        return
    try:
        client = mqtt.Client()
        client.on_connect = _on_connect
        client.on_disconnect = _on_disconnect
        client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
        client.loop_start()
        _mqtt_client = client
        print(f"MQTT: connected to {MQTT_HOST}:{MQTT_PORT}")
    except Exception as e:
        print(f"MQTT: broker unavailable ({e}), continuing without MQTT")
        _mqtt_client = None


def mqtt_publish(topic, payload, retain=True):
    if _mqtt_client is None:
        return
    try:
        _mqtt_client.publish(topic, payload, retain=retain)
    except Exception as e:
        print(f"MQTT: publish error on {topic}: {e}")


def publish_status():
    """Publish per-item sensor topics and the global summary. Opens its own DB connection."""
    if _mqtt_client is None:
        return
    conn = get_db()
    try:
        items = conn.execute('SELECT * FROM items').fetchall()
        summary = []
        for item in items:
            u = compute_urgency(item)
            slug = slugify(item['name'])
            ds = u['days_since_changed']
            du = u['days_until_due']
            ratio = u['urgency_ratio']
            # Per-item sensor topics (individual, HA-friendly)
            mqtt_publish(f'maintenance/{slug}/last_changed', item['last_changed'] or 'never')
            mqtt_publish(f'maintenance/{slug}/state', u['state'])
            mqtt_publish(f'maintenance/{slug}/days_since', str(ds) if ds is not None else 'unknown')
            mqtt_publish(f'maintenance/{slug}/days_until_due', str(du) if du is not None else 'unknown')
            mqtt_publish(f'maintenance/{slug}/urgency_ratio', str(ratio) if ratio is not None else 'unknown')
            summary.append({
                'name': item['name'],
                'slug': slug,
                'days_since': ds,
                'urgency_ratio': ratio,
                'state': u['state'],
            })
        # Global JSON summary
        mqtt_publish('maintenance/status', json.dumps(summary))
    finally:
        conn.close()


def _clear_item_topics(name):
    """Clear retained MQTT topics for a deleted item by publishing empty payloads."""
    slug = slugify(name)
    for subtopic in ('last_changed', 'state', 'days_since', 'days_until_due', 'urgency_ratio'):
        mqtt_publish(f'maintenance/{slug}/{subtopic}', '')


def start_mqtt_refresh_thread():
    """Background thread: republish all MQTT status every MQTT_REFRESH_INTERVAL seconds."""
    def loop():
        while True:
            time.sleep(MQTT_REFRESH_INTERVAL)
            publish_status()
    t = threading.Thread(target=loop, daemon=True, name='mqtt-refresh')
    t.start()
    print(f"MQTT: refresh thread started (interval={MQTT_REFRESH_INTERVAL}s)")


# ── Flask Routes ──────────────────────────────────────────────────────────────

@app.route('/')
def index():
    return render_template('index.html')


@app.route('/api/items', methods=['GET'])
def get_items():
    conn = get_db()
    rows = conn.execute('SELECT * FROM items').fetchall()
    conn.close()
    result = [item_to_dict(r) for r in rows]
    result.sort(
        key=lambda x: x['urgency_ratio'] if x['urgency_ratio'] is not None else float('inf'),
        reverse=True
    )
    return jsonify(result)


@app.route('/api/items', methods=['POST'])
def create_item():
    data = request.get_json()
    if not data or not str(data.get('name', '')).strip():
        return jsonify({'error': 'name is required'}), 400

    name = str(data['name']).strip()
    notes = str(data.get('notes', '') or '').strip() or None
    last_changed = str(data.get('last_changed', '') or '').strip() or None

    try:
        interval_days = int(data.get('interval_days', 30))
        critical_days = int(data.get('critical_days', 60))
    except (TypeError, ValueError):
        return jsonify({'error': 'interval_days and critical_days must be integers'}), 400

    if interval_days < 1 or critical_days < 1:
        return jsonify({'error': 'interval_days and critical_days must be at least 1'}), 400

    if last_changed:
        try:
            date.fromisoformat(last_changed)
        except ValueError:
            return jsonify({'error': 'last_changed must be YYYY-MM-DD'}), 400

    conn = get_db()
    try:
        cursor = conn.execute(
            'INSERT INTO items (name, interval_days, critical_days, last_changed, notes) VALUES (?,?,?,?,?)',
            (name, interval_days, critical_days, last_changed, notes)
        )
        item_id = cursor.lastrowid
        conn.commit()
    except sqlite3.IntegrityError:
        conn.close()
        return jsonify({'error': 'An item with this name already exists'}), 409

    item = conn.execute('SELECT * FROM items WHERE id = ?', (item_id,)).fetchone()
    conn.close()
    publish_status()
    return jsonify(item_to_dict(item)), 201


@app.route('/api/items/<int:item_id>', methods=['PUT'])
def update_item(item_id):
    data = request.get_json()
    if not data:
        return jsonify({'error': 'Request body required'}), 400

    conn = get_db()
    item = conn.execute('SELECT * FROM items WHERE id = ?', (item_id,)).fetchone()
    if not item:
        conn.close()
        return jsonify({'error': 'Item not found'}), 404

    name = str(data.get('name', item['name']) or item['name']).strip() or item['name']
    notes = str(data.get('notes', item['notes']) or '').strip() or None
    last_changed = str(data.get('last_changed', item['last_changed']) or '').strip() or None

    try:
        interval_days = int(data.get('interval_days', item['interval_days']))
        critical_days = int(data.get('critical_days', item['critical_days']))
    except (TypeError, ValueError):
        conn.close()
        return jsonify({'error': 'interval_days and critical_days must be integers'}), 400

    if interval_days < 1 or critical_days < 1:
        conn.close()
        return jsonify({'error': 'interval_days and critical_days must be at least 1'}), 400

    if last_changed:
        try:
            date.fromisoformat(last_changed)
        except ValueError:
            conn.close()
            return jsonify({'error': 'last_changed must be YYYY-MM-DD'}), 400

    try:
        conn.execute(
            'UPDATE items SET name=?, interval_days=?, critical_days=?, last_changed=?, notes=? WHERE id=?',
            (name, interval_days, critical_days, last_changed, notes, item_id)
        )
        conn.commit()
    except sqlite3.IntegrityError:
        conn.close()
        return jsonify({'error': 'An item with this name already exists'}), 409

    updated = conn.execute('SELECT * FROM items WHERE id = ?', (item_id,)).fetchone()
    conn.close()
    publish_status()
    return jsonify(item_to_dict(updated))


@app.route('/api/items/<int:item_id>', methods=['DELETE'])
def delete_item(item_id):
    conn = get_db()
    item = conn.execute('SELECT * FROM items WHERE id = ?', (item_id,)).fetchone()
    if not item:
        conn.close()
        return jsonify({'error': 'Item not found'}), 404

    name = item['name']
    conn.execute('DELETE FROM items WHERE id = ?', (item_id,))
    conn.commit()
    conn.close()

    _clear_item_topics(name)  # clear retained MQTT messages for deleted item
    publish_status()
    return jsonify({'success': True})


@app.route('/api/items/<int:item_id>/mark_changed', methods=['POST'])
def mark_changed(item_id):
    data = request.get_json(silent=True) or {}
    note = str(data.get('note', '') or '').strip() or None

    conn = get_db()
    item = conn.execute('SELECT * FROM items WHERE id = ?', (item_id,)).fetchone()
    if not item:
        conn.close()
        return jsonify({'error': 'Item not found'}), 404

    today_str = date.today().isoformat()
    now_ts = int(time.time())

    conn.execute('UPDATE items SET last_changed = ? WHERE id = ?', (today_str, item_id))
    conn.execute(
        'INSERT INTO history (item_id, changed_date, note, recorded_at) VALUES (?,?,?,?)',
        (item_id, today_str, note, now_ts)
    )
    conn.commit()

    updated = conn.execute('SELECT * FROM items WHERE id = ?', (item_id,)).fetchone()
    conn.close()

    publish_status()
    return jsonify(item_to_dict(updated))


@app.route('/api/items/<int:item_id>/history', methods=['GET'])
def get_history(item_id):
    conn = get_db()
    item = conn.execute('SELECT id FROM items WHERE id = ?', (item_id,)).fetchone()
    if not item:
        conn.close()
        return jsonify({'error': 'Item not found'}), 404

    rows = conn.execute(
        'SELECT * FROM history WHERE item_id = ? ORDER BY recorded_at DESC',
        (item_id,)
    ).fetchall()
    conn.close()
    return jsonify([dict(r) for r in rows])


# ── Seed Data (uncomment to populate for testing) ─────────────────────────────

# def seed_data():
#     items = [
#         ("Brita Filter",  90, 180, "2024-01-15", "Replace pitcher filter"),
#         ("HVAC Filter",   90, 180, "2024-02-01", "16x25x1 MERV-8"),
#         ("Shower Filter", 180, 365, "2023-12-01", ""),
#         ("Brush Teeth",   1,   2,  "2024-04-12", "Morning routine"),
#         ("Vacuum",        7,  14,  "2024-04-10", "Focus on living room"),
#         ("Mop Floors",    14, 30,  "2024-04-01", ""),
#     ]
#     conn = get_db()
#     for name, interval, critical, last_changed, notes in items:
#         conn.execute(
#             'INSERT OR IGNORE INTO items (name, interval_days, critical_days, last_changed, notes) VALUES (?,?,?,?,?)',
#             (name, interval, critical, last_changed, notes or None)
#         )
#     conn.commit()
#     conn.close()
#     print("Seed data inserted.")


# ── Entry Point ───────────────────────────────────────────────────────────────

if __name__ == '__main__':
    debug = os.environ.get('FLASK_DEBUG', '0') == '1'
    init_db()
    # seed_data()  # uncomment once to populate example data, then comment out again

    # In debug/reloader mode the Werkzeug reloader spawns a child process
    # (WERKZEUG_RUN_MAIN='true') that actually serves requests. Only that process
    # should connect to MQTT and start background threads.
    is_main_process = not debug or os.environ.get('WERKZEUG_RUN_MAIN') == 'true'
    if is_main_process:
        setup_mqtt()
        publish_status()
        start_mqtt_refresh_thread()

    app.run(host='0.0.0.0', port=5002, debug=debug)
