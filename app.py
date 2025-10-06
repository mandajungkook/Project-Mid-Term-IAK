import os
import secrets
from datetime import datetime, timezone, timedelta
from flask import Flask, request, jsonify, render_template, redirect, url_for, session
import firebase_admin
from firebase_admin import credentials, firestore
from collections import Counter, defaultdict
import os
import json
import time
import hmac
import hashlib
import requests
import threading
from datetime import datetime, timezone, timedelta

from flask import Flask, request, jsonify, render_template, redirect, url_for
import firebase_admin
from firebase_admin import credentials, firestore
import os
from functools import wraps
from flask import session, redirect, url_for, render_template, request, jsonify
import pandas as pd

# =====================[ FIREBASE CONFIG ]=====================
SERVICE_ACCOUNT_PATH = "IAK DISTRIBUTOR C.json"
PROJECT_ID = "iak-distributor-c"

cred = credentials.Certificate(SERVICE_ACCOUNT_PATH)
firebase_admin.initialize_app(cred, {"projectId": PROJECT_ID})
db = firestore.client()

# =====================[ FLASK APP ]=====================
app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY", "secret-dev")

EVENT_STATUS_UPDATED = "shipment.status.updated"

# =====================[ FALLBACK ROUTE TABLE (optional) ]=====================
ROUTE_TABLE = {
    ("malang", "surabaya"): {
        "price_base": 20000,
        "eta_days": 2,
        "distributor_id": 1,
        "distributor_name": "PT Kuda Lumping Angkasa Tbk",
        "per_kg_factor": 0.7,
        "included_kg": 1
    },
    ("malang", "banyuwangi"): {
        "price_base": 35000,
        "eta_days": 3,
        "distributor_id": 1,
        "distributor_name": "PT Kuda Lumping Angkasa Tbk",
        "per_kg_factor": 0.7,
        "included_kg": 1
    },
    ("gresik", "surabaya"): {
        "price_base": 15000,
        "eta_days": 2,
        "distributor_id": 1,
        "distributor_name": "PT Kuda Lumping Angkasa Tbk",
        "per_kg_factor": 0.7,
        "included_kg": 1
    },
    ("gresik", "banyuwangi"): {
        "price_base": 40000,
        "eta_days": 4,
        "distributor_id": 1,
        "distributor_name": "PT Kuda Lumping Angkasa Tbk",
        "per_kg_factor": 0.7,
        "included_kg": 1
    },
}

STATUS_LIST = [
    "Pesanan anda sedang kami proses",
    "Kurir berangkat mengambil paket",
    "Kurir mengirim paket",
    "Paket telah sampai di Gudang Sortir",
    "Paket Keluar dari Gudang Sortir",
    "Kurir menuju ke lokasi anda",
    "Paket telah sampai di lokasi anda",
    "Pesanan Selesai",
]

def _build_status_event(doc_after: dict, old_status: str, new_status: str) -> dict:

    if new_status == "Pesanan anda sedang kami proses":
        status_now = "CREATED"
    elif new_status == "Pesanan Selesai":
        status_now = "DELIVERED"
    else:
        status_now = "ON_DELIVERY"

    items = []
    raw_items = doc_after.get("barang_dipesan")
    if isinstance(raw_items, list) and len(raw_items) > 0:

        for it in raw_items:
            items.append({
                "id_barang": (str(it.get("id_barang", "")).strip() or None),
                "nama_barang": str(it.get("nama_barang", "")).strip(),
                "kuantitas": int(it.get("kuantitas", 0) or 0),
            })
    else:

        if doc_after.get("nama_barang"):
            items.append({
                "id_barang": None,
                "nama_barang": str(doc_after.get("nama_barang")).strip(),
                "kuantitas": int(doc_after.get("kuantitas", 0) or 0),
            })

    total_kuantitas = (
        doc_after.get("total_kuantitas")
        or doc_after.get("kuantitas")
        or sum((it.get("kuantitas") or 0) for it in items)
        or 0
    )

    biaya_pengiriman = (
        doc_after.get("biaya_pengiriman")
        or doc_after.get("harga_pengiriman")
        or 0
    )

    route = {
        "origin": doc_after.get("asal_pengirim") or doc_after.get("asal_supplier"),
        "destination": doc_after.get("tujuan") or doc_after.get("tujuan_retail"),
    }

    order_info = {
        "id_order": doc_after.get("id_order"),
        "id_retail": doc_after.get("id_retail"),
        "supplier": doc_after.get("nama_supplier"),
        "distributor": doc_after.get("nama_distributor") or doc_after.get("distributor_name"),
    }

    return {
        "id": f"evt_{secrets.token_hex(8)}",
        "type": EVENT_STATUS_UPDATED,
        "created_at": now_iso(),
        "version": 1,
        "data": {
            "no_resi": doc_after.get("no_resi"),
            "doc_id": doc_after.get("doc_id"),
            "old_status": old_status,
            "new_status": new_status,
            "status_now": status_now,
            "route": route,
            "order": order_info,                
            "items": items,                     
            "total_kuantitas": int(total_kuantitas),
            "biaya_pengiriman": int(biaya_pengiriman),
            "updated_at": now_iso(),
        }
    }


RETAIL_ENDPOINTS = {
    1: "http://192.168.1.54:5000/api/distributor-events",
    2: "https://2eb51f88395a.ngrok-free.app/api/distributor-events"
}

POST_TIMEOUT_SECS = 5
MAX_RETRIES = 3
BACKOFF_BASE = 0.7

def _direct_post_one(url, event):
    """Kirim 1 event ke 1 URL."""
    body = json.dumps(event, ensure_ascii=False).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "distributor-direct/1.0",
        "X-Event-Type": event["type"],
        "X-Event-Id": event["id"],
    }
    try:
        r = requests.post(url, data=body, headers=headers, timeout=POST_TIMEOUT_SECS)
        return (200 <= r.status_code < 300), f"{r.status_code} {r.text[:200]}"
    except Exception as e:
        return False, str(e)

def _direct_broadcast(event: dict):
    data = event.get("data", {})
    no_resi = data.get("no_resi", "?")
    new_status = data.get("new_status", "?")
    status_now = data.get("status_now", "?")

    doc_id = data.get("doc_id")
    doc = db.collection(COL_SHIPMENTS).document(doc_id).get()
    if not doc.exists:
        app.logger.warning(f"[Direct] doc_id {doc_id} tidak ditemukan di Firestore.")
        return

    shipment = doc.to_dict()
    id_retail = shipment.get("id_retail")

    target_url = RETAIL_ENDPOINTS.get(id_retail)
    if not target_url:
        app.logger.warning(f"[Direct] id_retail={id_retail} belum terdaftar di RETAIL_ENDPOINTS.")
        return

    success = False
    last_err = ""
    for i in range(MAX_RETRIES):
        ok, info = _direct_post_one(target_url, event)
        if ok:
            success = True
            app.logger.info(
                f"[Direct ] Sent → {target_url} | id_retail={id_retail} | Resi: {no_resi} | Status: {new_status} | Category: {status_now}"
            )
            break
        last_err = info
        time.sleep((BACKOFF_BASE * (2 ** i)) + (0.05 * i))
    if not success:
        app.logger.error(f"[Direct ] Failed POST {target_url}: {last_err}")


def _direct_broadcast_async(event):
    th = threading.Thread(target=_direct_broadcast, args=(event,), daemon=True)
    th.start()

@app.route("/api/broadcast-test", methods=["POST"])
def api_broadcast_test():

    data = request.get_json(force=True) or {}
    no_resi = (data.get("no_resi") or "").strip()
    if not no_resi:
        return jsonify({"status": "error", "message": "no_resi wajib"}), 400

    aktif = db.collection(COL_SHIPMENTS).where("no_resi", "==", no_resi).limit(1).get()
    if not aktif:
        return jsonify({"status": "error", "message": "resi tidak ditemukan di aktif"}), 404

    d = aktif[0].to_dict()
    event = _build_status_event(d, old_status=d.get("status"), new_status=d.get("status"))

    id_retail = d.get("id_retail")
    target_url = RETAIL_ENDPOINTS.get(id_retail)

    if not target_url:
        return jsonify({"status": "error", "message": f"id_retail {id_retail} tidak memiliki endpoint terdaftar."}), 404

    _direct_broadcast_async(event)

    return jsonify({
        "status": "success",
        "broadcasted": True,
        "id_retail": id_retail,
        "target_url": target_url,
        "no_resi": no_resi,
        "status_now": event["data"].get("status_now"),
        "event_type": event.get("type")
    }), 200

@app.route("/health", methods=["GET"])
def health():
    return jsonify({
        "ok": True,
        "time": now_iso(),
        "retail_endpoints": RETAIL_ENDPOINTS  
    }), 200 


























# Nama koleksi Firestore
COL_QUOTES    = "tb_quote"
COL_SHIPMENTS = "tb_pengiriman"
COL_HISTORY   = "tb_histori"

# =====================[ UTILITIES ]=====================
def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def today_ymd() -> str:
    return datetime.now().strftime("%Y-%m-%d")

def add_days_ymd(days: int) -> str:
    return (datetime.now() + timedelta(days=days)).strftime("%Y-%m-%d")

def gen_resi() -> str:
    ts = datetime.now().strftime("%Y%m%d")
    rand = secrets.token_hex(3).upper()
    return f"RESI-{ts}-{rand[:6]}"

def get_route_from_firestore(origin: str, destination: str):
    """Baca rute dari Firestore (koleksi 'routes')."""
    o = (origin or "").strip().lower()
    d = (destination or "").strip().lower()
    doc = db.collection("routes").document(f"{o}_{d}").get()
    if doc.exists:
        return doc.to_dict()
    q = db.collection("routes").where("origin", "==", o).where("destination", "==", d).get()
    return q[0].to_dict() if q else None

def route_info(asal: str, tujuan: str):
    """Prioritaskan Firestore, fallback ke ROUTE_TABLE lokal PT Kuda Lumping Angkasa Tbk."""
    fs = get_route_from_firestore(asal, tujuan)
    if fs:
        return {
            "price_base":       int(fs.get("price_base", 0)),
            "eta_days":         int(fs.get("eta_days", 1)),
            "distributor_id":   int(fs.get("distributor_id", 1)),
            "distributor_name": str(fs.get("distributor_name", "PT Kuda Lumping Angkasa Tbk")),
            "per_kg_factor":    float(fs.get("per_kg_factor", 0.7)),
            "included_kg":      int(fs.get("included_kg", 1)),
        }

    # fallback ke ROUTE_TABLE lokal
    key = ((asal or "").strip().lower(), (tujuan or "").strip().lower())
    route = ROUTE_TABLE.get(key)
    if route:
        return route

    return None

def eta_text(days: int) -> str:
    return "1 hari" if days == 1 else f"{days} hari"

def calc_price(price_base: int, qty_kg: int, per_kg_factor: float = 0.7, included_kg: int = 1) -> int:
    """
    total = price_base (untuk included_kg pertama)
          + (max(qty - included_kg, 0) * per_kg_factor * price_base)
    Dibulatkan ke integer rupiah.
    """
    if qty_kg <= 0:
        return 0
    extra_kg = max(qty_kg - included_kg, 0)
    extra_cost = extra_kg * per_kg_factor * price_base
    return int(round(price_base + extra_cost))

def _direct_broadcast_async(event):
    th = threading.Thread(target=_direct_broadcast, args=(event,), daemon=True)
    th.start()

def _direct_broadcast(event: dict):
    data = event.get("data", {})
    no_resi = data.get("no_resi", "?")
    new_status = data.get("new_status", "?")
    status_now = data.get("status_now", "?")

    doc_id = data.get("doc_id")
    doc = db.collection(COL_SHIPMENTS).document(doc_id).get()
    if not doc.exists:
        app.logger.warning(f"[Direct] doc_id {doc_id} tidak ditemukan di Firestore.")
        return

    shipment = doc.to_dict()
    id_retail = shipment.get("id_retail")

    target_url = RETAIL_ENDPOINTS.get(id_retail)
    if not target_url:
        app.logger.warning(f"[Direct] id_retail={id_retail} belum terdaftar di RETAIL_ENDPOINTS.")
        return

    success = False
    last_err = ""
    for i in range(MAX_RETRIES):
        ok, info = _direct_post_one(target_url, event)
        if ok:
            success = True
            app.logger.info(
                f"[Direct ] Sent → {target_url} | id_retail={id_retail} | Resi: {no_resi} | Status: {new_status} | Category: {status_now}"
            )
            break
        last_err = info
        time.sleep((BACKOFF_BASE * (2 ** i)) + (0.05 * i))
    if not success:
        app.logger.error(f"[Direct ] Failed POST {target_url}: {last_err}")

def get_all_routes():
    """Fetch all routes from the Firestore collection."""
    docs = db.collection("routes").stream()
    return [d.to_dict() for d in docs]

# =====================[ ANALYTICS FUNCTIONS - UPDATED ]=====================
def get_inventory_analytics(period="all"):
    """Generate inventory-specific analytics with period filter"""
    aktif_docs = db.collection(COL_SHIPMENTS).stream()
    history_docs = db.collection(COL_HISTORY).stream()
    
    aktif_list = [d.to_dict() for d in aktif_docs]
    history_list = [d.to_dict() for d in history_docs]
    all_shipments = aktif_list + history_list
    
    if not all_shipments:
        return None
    
    # Filter by period
    today = datetime.now()
    if period == "daily":
        filtered = [s for s in all_shipments if s.get("tanggal_pembelian") == today.strftime("%Y-%m-%d")]
    elif period == "monthly":
        current_month = today.strftime("%Y-%m")
        filtered = [s for s in all_shipments if (s.get("tanggal_pembelian", "")[:7]) == current_month]
    else:  # all
        filtered = all_shipments
    
    if not filtered:
        return None
    
    # Status Distribution
    status_counter = Counter([s.get("status", "Unknown") for s in all_shipments])
    
    # Daily Trend (last 30 days)
    date_counter = defaultdict(int)
    for s in all_shipments:
        tanggal = s.get("tanggal_pembelian", "")
        if tanggal:
            date_counter[tanggal] += 1
    
    today = datetime.now()
    trend_dates = [(today - timedelta(days=i)).strftime("%Y-%m-%d") for i in range(29, -1, -1)]
    trend_counts = [date_counter.get(d, 0) for d in trend_dates]
    
    # Items by Supplier
    supplier_items = defaultdict(lambda: defaultdict(int))
    for s in all_shipments:
        supplier = s.get("nama_supplier", "Unknown")
        barang = s.get("barang_dipesan", [])
        if isinstance(barang, list):
            for b in barang:
                nama = b.get("nama_barang", "Unknown")
                qty = b.get("kuantitas", 0)
                supplier_items[supplier][nama] += qty
    
    # Get unique suppliers
    suppliers = list(supplier_items.keys())[:2]  # Top 2 suppliers
    supplier_data = {}
    for supplier in suppliers:
        items = sorted(supplier_items[supplier].items(), key=lambda x: x[1], reverse=True)[:10]
        supplier_data[supplier] = {
            "labels": [item[0] for item in items],
            "counts": [item[1] for item in items]
        }
    
    # Route Destinations
    route_counter = defaultdict(int)
    for s in all_shipments:
        asal = s.get("asal_supplier") or s.get("asal_pengirim", "")
        tujuan = s.get("tujuan_retail") or s.get("tujuan", "")
        if asal and tujuan:
            route = f"{asal} → {tujuan}"
            route_counter[route] += 1
    
    top_routes = sorted(route_counter.items(), key=lambda x: x[1], reverse=True)[:10]
    
    # Supplier Shipment Count
    supplier_shipment_count = Counter([s.get("nama_supplier", "Unknown") for s in all_shipments])
    top_suppliers = supplier_shipment_count.most_common(5)
    
    return {
        "status_labels": list(status_counter.keys()),
        "status_counts": list(status_counter.values()),
        "trend_dates": [d[-5:] for d in trend_dates],
        "trend_counts": trend_counts,
        "suppliers": suppliers,
        "supplier_data": supplier_data,
        "route_labels": [r[0] for r in top_routes],
        "route_counts": [r[1] for r in top_routes],
        "supplier_shipment_labels": [s[0] for s in top_suppliers],
        "supplier_shipment_counts": [s[1] for s in top_suppliers],
    }

def get_finance_analytics(period="all"):
    """Generate finance analytics with period filter"""
    aktif_docs = db.collection(COL_SHIPMENTS).stream()
    history_docs = db.collection(COL_HISTORY).stream()
    
    aktif_list = [d.to_dict() for d in aktif_docs]
    history_list = [d.to_dict() for d in history_docs]
    all_shipments = aktif_list + history_list
    
    if not all_shipments:
        return None
    
    # Filter by period
    today = datetime.now()
    if period == "daily":
        filtered = [s for s in all_shipments if s.get("tanggal_pembelian") == today.strftime("%Y-%m-%d")]
    elif period == "monthly":
        current_month = today.strftime("%Y-%m")
        filtered = [s for s in all_shipments if (s.get("tanggal_pembelian", "")[:7]) == current_month]
    else:  # all
        filtered = all_shipments
    
    # Total Revenue
    total_revenue = sum(s.get("biaya_pengiriman", 0) for s in filtered)
    
    # Revenue per Route
    route_revenue = defaultdict(int)
    for s in filtered:
        asal = s.get("asal_supplier") or s.get("asal_pengirim", "")
        tujuan = s.get("tujuan_retail") or s.get("tujuan", "")
        if asal and tujuan:
            route = f"{asal} → {tujuan}"
            route_revenue[route] += s.get("biaya_pengiriman", 0)
    
    sorted_routes = sorted(route_revenue.items(), key=lambda x: x[1], reverse=True)[:10]
    
    # Revenue per Supplier
    supplier_revenue = defaultdict(int)
    for s in filtered:
        supplier = s.get("nama_supplier", "Unknown")
        supplier_revenue[supplier] += s.get("biaya_pengiriman", 0)
    
    sorted_suppliers = sorted(supplier_revenue.items(), key=lambda x: x[1], reverse=True)[:10]
    
    return {
        "total_revenue": total_revenue,
        "route_labels": [r[0] for r in sorted_routes],
        "route_revenue": [r[1] for r in sorted_routes],
        "supplier_labels": [s[0] for s in sorted_suppliers],
        "supplier_revenue": [s[1] for s in sorted_suppliers],
    }

# =====================[ EXISTING ROUTES ]=====================
@app.route("/api/quote", methods=["POST"])
def quote_price():
    data = request.get_json(force=True) or {}
    asal = (data.get("asal_pengirim") or "").strip()
    tujuan = (data.get("tujuan") or "").strip()
    if "kuantitas" not in data:
        return jsonify({"status":"error","message":"kuantitas wajib."}), 400
    try:
        kuantitas = int(data.get("kuantitas"))
    except Exception:
        return jsonify({"status":"error","message":"kuantitas harus angka."}), 400

    if not asal or not tujuan:
        return jsonify({"status": "error", "message": "asal_pengirim dan tujuan wajib."}), 400

    info = route_info(asal, tujuan)
    if not info or info.get("price_base") is None:
        return jsonify({"status": "error", "message": "Rute tidak terdaftar."}), 404

    price_base    = int(info["price_base"])
    per_kg_factor = float(info.get("per_kg_factor", 0.7))
    included_kg   = int(info.get("included_kg", 1))
    total_price   = calc_price(price_base, kuantitas, per_kg_factor, included_kg)

    eta_days_val     = int(info.get("eta_days", 1))
    distributor_id   = int(info.get("distributor_id", 2))
    distributor_name = str(info.get("distributor_name", "PT Ikan Terbang Makmur Sejahtera TBK"))
    eta_txt  = eta_text(eta_days_val)
    eta_date = add_days_ymd(eta_days_val)

    quote_id = f"Q-{secrets.token_hex(6)}".upper()
    payload = {
        "quote_id": quote_id,
        "asal_pengirim": asal,
        "tujuan": tujuan,
        "kuantitas": kuantitas,
        "currency": "IDR",
        "harga_dasar": price_base,
        "per_kg_factor": per_kg_factor,
        "included_kg": included_kg,
        "harga_pengiriman": total_price,
        "distributor_id": distributor_id,
        "distributor_name": distributor_name,
        "id_distributor": distributor_id,
        "nama_distributor": distributor_name,
        "eta_days": eta_days_val,
        "eta_text": eta_txt,
        "eta_delivery_date": eta_date,
        "generated_at": now_iso(),
        "valid_until": today_ymd(),
    }
    db.collection(COL_QUOTES).document(quote_id).set(payload)
    resp = dict(payload); resp["status"] = "success"
    return jsonify(resp), 200

@app.route("/api/shipments", methods=["POST"])
def api_shipments():
    data = request.get_json(force=True) or {}

    missing = []
    for fld in ["id_order", "id_retail", "nama_supplier", "asal_supplier", "tujuan_retail", "barang_dipesan"]:
        if fld not in data or data[fld] in (None, "", []):
            missing.append(fld)
    if missing:
        return jsonify({"status": "error", "message": f"Field wajib hilang: {', '.join(missing)}"}), 400

    try:
        id_order = int(data["id_order"])
        id_retail = int(data["id_retail"])
    except Exception:
        return jsonify({"status": "error", "message": "id_order dan id_retail harus angka."}), 400

    nama_supplier = str(data["nama_supplier"]).strip()
    nama_distributor_in = str(data.get("nama_distributor", "")).strip()
    asal = str(data["asal_supplier"]).strip()
    tujuan = str(data["tujuan_retail"]).strip()

    items_in = data.get("barang_dipesan") or []
    if not isinstance(items_in, list) or len(items_in) == 0:
        return jsonify({"status": "error", "message": "barang_dipesan harus list dan tidak kosong."}), 400

    items = []
    total_kuantitas = 0
    for it in items_in:
        try:
            iid = str(it.get("id_barang", "")).strip()
            nm  = str(it.get("nama_barang", "")).strip()
            qty = int(it.get("kuantitas", 0))
        except Exception:
            return jsonify({"status": "error", "message": "kuantitas item harus angka."}), 400
        if not iid or not nm or qty <= 0:
            return jsonify({"status": "error", "message": "Setiap item wajib id_barang, nama_barang, kuantitas > 0."}), 400
        total_kuantitas += qty
        items.append({"id_barang": iid, "nama_barang": nm, "kuantitas": qty})

    info = route_info(asal, tujuan)
    if not info or info.get("price_base") is None:
        return jsonify({"status": "error", "message": "Rute tidak terdaftar."}), 404

    price_base    = int(info["price_base"])
    per_kg_factor = float(info.get("per_kg_factor", 0.7))
    included_kg   = int(info.get("included_kg", 1))
    total_price   = calc_price(price_base, total_kuantitas, per_kg_factor, included_kg)

    eta_days_val     = int(info.get("eta_days", 1))
    distributor_id   = int(info.get("distributor_id", 2))
    distributor_name = nama_distributor_in if nama_distributor_in else str(info.get("distributor_name", "PT Ikan Terbang Makmur Sejahtera TBK"))

    eta_txt  = eta_text(eta_days_val)
    eta_date = add_days_ymd(eta_days_val)

    no_resi = gen_resi()
    doc_id = f"PG-{secrets.token_hex(5)}".upper()

    doc = {
        "doc_id": doc_id,
        "no_resi": no_resi,
        "biaya_pengiriman": total_price,
        "status": STATUS_LIST[0],
        "id_order": id_order,
        "id_retail": id_retail,
        "nama_supplier": nama_supplier,
        "nama_distributor": distributor_name,
        "asal_supplier": asal,
        "tujuan_retail": tujuan,
        "barang_dipesan": items,
        "total_kuantitas": total_kuantitas,
        "currency": "IDR",
        "harga_dasar": price_base,
        "per_kg_factor": per_kg_factor,
        "included_kg": included_kg,
        "distributor_id": distributor_id,
        "eta_days": eta_days_val,
        "eta_text": eta_txt,
        "eta_delivery_date": eta_date,
        "tanggal_pembelian": today_ymd(),
        "created_at": now_iso(),
    }
    db.collection(COL_SHIPMENTS).document(doc_id).set(doc)

    return jsonify({
        "status": "success",
        "id_pengiriman": doc_id,
        "no_resi": no_resi,
        "biaya_pengiriman": total_price,
        "status_pengiriman": doc["status"],
        "currency": "IDR",
        "eta_days": eta_days_val,
        "eta_text": eta_txt,
        "eta_delivery_date": eta_date
    }), 201

@app.route("/api/distributor", methods=["GET"])
def get_distributor_info():
    distributor_info = {
        "id_distributor": 1,
        "nama_distributor": "PT Kuda Lumping Angkasa Tbk",
        "alamat_kantor": "Jl. Raya Industri No. 108, Sidoarjo, Jawa Timur, Indonesia",
        "sejarah": (
            "PT Kuda Lumping Angkasa Tbk didirikan pada tahun 2001 sebagai perusahaan "
            "distribusi logistik regional. Awalnya hanya melayani area Jawa Timur, "
            "namun dalam waktu kurang dari satu dekade, perusahaan ini berhasil memperluas "
            "jaringannya ke seluruh Jawa dan Bali. Dengan filosofi layanan cepat, aman, "
            "dan terpercaya, PT Kuda Lumping Angkasa Tbk kini menjadi salah satu distributor "
            "unggulan dengan ribuan pengiriman setiap bulannya."
        ),
        "cabang": [
            {
                "nama_cabang": "Cabang Surabaya",
                "alamat": "Jl. Ahmad Yani No. 45, Surabaya, Jawa Timur"
            },
            {
                "nama_cabang": "Cabang Malang",
                "alamat": "Jl. Soekarno Hatta No. 12, Malang, Jawa Timur"
            },
            {
                "nama_cabang": "Cabang Banyuwangi",
                "alamat": "Jl. Gatot Subroto No. 7, Banyuwangi, Jawa Timur"
            },
            {
                "nama_cabang": "Cabang Denpasar",
                "alamat": "Jl. Imam Bonjol No. 88, Denpasar, Bali"
            }
        ],
        "kontak": {
            "telepon": "+62-31-5551234",
            "email": "info@kudalumpingangkasa.co.id",
            "website": "https://www.kudalumpingangkasa.co.id"
        }
    }

    return jsonify({"status": "success", "distributor": distributor_info}), 200

@app.route("/status", methods=["GET"])
def get_status():
    no_resi = (request.args.get("no_resi") or "").strip()
    if not no_resi:
        return jsonify({"status": "error", "message": "no_resi wajib."}), 400

    aktif = db.collection(COL_SHIPMENTS).where("no_resi", "==", no_resi).get()
    if aktif:
        d = aktif[0].to_dict()
        return jsonify({
            "status": "success",
            "no_resi": d["no_resi"],
            "status_pengiriman": d["status"],
            "asal": d.get("asal_pengirim") or d.get("asal_supplier"),
            "tujuan": d.get("tujuan") or d.get("tujuan_retail"),
            "currency": d.get("currency", "IDR"),
            "harga_pengiriman": d.get("harga_pengiriman") or d.get("biaya_pengiriman"),
            "harga_dasar": d.get("harga_dasar"),
            "per_kg_factor": d.get("per_kg_factor"),
            "included_kg": d.get("included_kg"),
            "distributor_id": d.get("distributor_id"),
            "distributor_name": d.get("distributor_name") or d.get("nama_distributor"),
            "eta_days": d.get("eta_days"),
            "eta_text": d.get("eta_text"),
            "eta_delivery_date": d.get("eta_delivery_date"),
            "tanggal_pembelian": d.get("tanggal_pembelian"),
        }), 200

    arsip = db.collection(COL_HISTORY).where("no_resi", "==", no_resi).get()
    if arsip:
        d = arsip[0].to_dict()
        return jsonify({
            "status": "success",
            "no_resi": d["no_resi"],
            "status_pengiriman": d["status"],
            "asal": d.get("asal_pengirim") or d.get("asal_supplier"),
            "tujuan": d.get("tujuan") or d.get("tujuan_retail"),
            "currency": d.get("currency", "IDR"),
            "harga_pengiriman": d.get("harga_pengiriman") or d.get("biaya_pengiriman"),
            "harga_dasar": d.get("harga_dasar"),
            "per_kg_factor": d.get("per_kg_factor"),
            "included_kg": d.get("included_kg"),
            "distributor_id": d.get("distributor_id"),
            "distributor_name": d.get("distributor_name") or d.get("nama_distributor"),
            "eta_days": d.get("eta_days"),
            "eta_text": d.get("eta_text"),
            "eta_delivery_date": d.get("eta_delivery_date"),
            "tanggal_pembelian": d.get("tanggal_pembelian"),
        }), 200

    return jsonify({"status": "error", "message": "Nomor resi tidak ditemukan."}), 404

@app.route("/cek_resi", methods=["GET"])
def public_cek_resi():
    no_resi = request.args.get("no_resi")
    
    if not no_resi:
        return render_template("cek_resi.html", 
                             no_resi=None, 
                             resi_data=None, 
                             error=None,
                             status_list=STATUS_LIST)
    
    no_resi = no_resi.strip()
    
    aktif_docs = db.collection(COL_SHIPMENTS).where("no_resi", "==", no_resi).get()
    
    if aktif_docs:
        data = aktif_docs[0].to_dict()
        
        current_status = data.get("status", "")
        try:
            status_index = STATUS_LIST.index(current_status) + 1
        except ValueError:
            status_index = 1
        
        resi_data = {
            "no_resi": data.get("no_resi"),
            "asal": data.get("asal_supplier") or data.get("asal_pengirim", "-"),
            "tujuan": data.get("tujuan_retail") or data.get("tujuan", "-"),
            "biaya": data.get("biaya_pengiriman", 0),
            "status": current_status,
            "eta_text": data.get("eta_text", "-"),
            "distributor": data.get("nama_distributor", "PT Kuda Lumping Angkasa Tbk"),
            "tanggal_pembelian": data.get("tanggal_pembelian", "-")
        }
        
        return render_template("cek_resi.html",
                             no_resi=no_resi,
                             resi_data=resi_data,
                             error=None,
                             status_list=STATUS_LIST,
                             status_index=status_index)
    
    history_docs = db.collection(COL_HISTORY).where("no_resi", "==", no_resi).get()
    
    if history_docs:
        data = history_docs[0].to_dict()
        status_index = len(STATUS_LIST) + 1
        
        resi_data = {
            "no_resi": data.get("no_resi"),
            "asal": data.get("asal_supplier") or data.get("asal_pengirim", "-"),
            "tujuan": data.get("tujuan_retail") or data.get("tujuan", "-"),
            "biaya": data.get("biaya_pengiriman", 0),
            "status": data.get("status", "Pesanan Selesai"),
            "eta_text": data.get("eta_text", "-"),
            "distributor": data.get("nama_distributor", "PT Kuda Lumping Angkasa Tbk"),
            "tanggal_pembelian": data.get("tanggal_pembelian", "-")
        }
        
        return render_template("cek_resi.html",
                             no_resi=no_resi,
                             resi_data=resi_data,
                             error=None,
                             status_list=STATUS_LIST,
                             status_index=status_index)
    
    return render_template("cek_resi.html",
                         no_resi=no_resi,
                         resi_data=None,
                         error="Nomor resi tidak ditemukan. Pastikan nomor resi yang Anda masukkan benar.",
                         status_list=STATUS_LIST)

@app.route("/", methods=["GET", "POST"])
def index():
    if request.method == "POST":
        username = request.form.get("username")
        password = request.form.get("password")
        
        if username == "admin" and password == "admin123":
            session['logged_in'] = True
            return redirect(url_for('admin_page'))
        else:
            return render_template("index.html", error="Invalid credentials, please try again.")
    
    return render_template("index.html")

@app.route("/admin", methods=["GET", "POST"])
def admin_page():
    if not session.get('logged_in'):
        return redirect(url_for('index'))
    
    nomor_resi = None
    status_text = None
    error = None
    if request.method == "POST":
        nomor_resi = (request.form.get("nomor_resi") or "").strip()
        if not nomor_resi:
            error = "Nomor resi wajib diisi."
        else:
            aktif = db.collection(COL_SHIPMENTS).where("no_resi", "==", nomor_resi).get()
            if aktif:
                status_text = aktif[0].to_dict().get("status")
            else:
                arsip = db.collection(COL_HISTORY).where("no_resi", "==", nomor_resi).get()
                if arsip:
                    status_text = arsip[0].to_dict().get("status")
                else:
                    error = "Nomor resi tidak ditemukan."

    aktif_docs = db.collection(COL_SHIPMENTS).order_by("created_at").stream()
    aktif = [d.to_dict() for d in aktif_docs]

    history_docs = db.collection(COL_HISTORY).order_by("created_at").stream()
    history = [d.to_dict() for d in history_docs]

    try:
        routes = get_all_routes()
    except Exception:
        routes = []
    
    # Get period from query param
    period = request.args.get('period', 'all')
    
    # Get analytics data
    inventory_analytics = get_inventory_analytics()
    finance_analytics = get_finance_analytics(period)
    
    # Get all unique suppliers
    all_shipments = aktif + history
    suppliers = list(set([s.get("nama_supplier", "Unknown") for s in all_shipments]))

    return render_template("admin.html", 
                           aktif=aktif, 
                           history=history, 
                           status_list=STATUS_LIST,
                           routes=routes, 
                           error=error, 
                           nomor_resi=nomor_resi, 
                           status=status_text,
                           inventory_analytics=inventory_analytics,
                           finance_analytics=finance_analytics,
                           suppliers=suppliers,
                           current_period=period,
                           tab_active='aktif')

@app.route("/admin/update/<doc_id>", methods=["POST"])
def update_status(doc_id):
    new_status = request.form.get("new_status")

    # Update status in Firestore
    db.collection(COL_SHIPMENTS).document(doc_id).update({
        "status": new_status
    })

    # Get the updated shipment document
    shipment_doc = db.collection(COL_SHIPMENTS).document(doc_id).get()
    shipment_data = shipment_doc.to_dict()

    # Create event for broadcasting
    old_status = shipment_data.get("status")
    event = _build_status_event(shipment_data, old_status, new_status)

    # Broadcast event asynchronously to the retail endpoint
    _direct_broadcast_async(event)

    # Archive the shipment if it is completed
    if new_status == "Pesanan Selesai":
        db.collection(COL_HISTORY).document(doc_id).set(shipment_data)
        db.collection(COL_SHIPMENTS).document(doc_id).delete()

    return redirect(url_for('admin_page'))

@app.route("/admin/archive/<doc_id>", methods=["POST"])
def archive_shipment(doc_id):
    shipment_doc = db.collection(COL_SHIPMENTS).document(doc_id).get()
    if shipment_doc.exists:
        shipment_data = shipment_doc.to_dict()
        db.collection(COL_HISTORY).document(doc_id).set(shipment_data)
        db.collection(COL_SHIPMENTS).document(doc_id).delete()
    
    return redirect(url_for('admin_page'))

@app.route("/admin/cek_resi", methods=["GET"])
def cek_resi():
    aktif_docs = db.collection(COL_SHIPMENTS).order_by("created_at").stream()
    aktif = [d.to_dict() for d in aktif_docs]

    history_docs = db.collection(COL_HISTORY).order_by("created_at").stream()
    history = [d.to_dict() for d in history_docs]

    try:
        routes = get_all_routes()
    except Exception:
        routes = []

    period = request.args.get('period', 'all')
    inventory_analytics = get_inventory_analytics()
    finance_analytics = get_finance_analytics(period)
    
    all_shipments = aktif + history
    suppliers = list(set([s.get("nama_supplier", "Unknown") for s in all_shipments]))

    no_resi = request.args.get("no_resi")
    if not no_resi:
        return render_template("admin.html", 
                             error="Nomor resi tidak boleh kosong.", 
                             aktif=aktif, 
                             history=history, 
                             routes=routes,
                             inventory_analytics=inventory_analytics,
                             finance_analytics=finance_analytics,
                             suppliers=suppliers,
                             current_period=period,
                             tab_active="routes")
    
    shipment_doc = db.collection(COL_SHIPMENTS).where("no_resi", "==", no_resi).get()
    if shipment_doc:
        resi_detail = shipment_doc[0].to_dict()
        return render_template("admin.html", 
                             resi_detail=resi_detail, 
                             aktif=aktif, 
                             history=history, 
                             routes=routes,
                             inventory_analytics=inventory_analytics,
                             finance_analytics=finance_analytics,
                             suppliers=suppliers,
                             current_period=period,
                             tab_active="routes")

    history_doc = db.collection(COL_HISTORY).where("no_resi", "==", no_resi).get()
    if history_doc:
        resi_detail = history_doc[0].to_dict()
        return render_template("admin.html", 
                             resi_detail=resi_detail, 
                             aktif=aktif, 
                             history=history, 
                             routes=routes,
                             inventory_analytics=inventory_analytics,
                             finance_analytics=finance_analytics,
                             suppliers=suppliers,
                             current_period=period,
                             tab_active="routes")
    
    return render_template("admin.html", 
                         error="Nomor resi tidak ditemukan.", 
                         aktif=aktif, 
                         history=history, 
                         routes=routes,
                         inventory_analytics=inventory_analytics,
                         finance_analytics=finance_analytics,
                         suppliers=suppliers,
                         current_period=period,
                         tab_active="routes")

@app.route("/logout")
def logout():
    session.pop('logged_in', None)
    return redirect(url_for('index'))

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "4000"))
    app.run(host="0.0.0.0", port=port, debug=True)