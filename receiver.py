from flask import Flask, request, jsonify
import hmac, hashlib

# samakan dengan 'secret' saat subscribe nanti
SHARED_SECRET = "shared-secret-32chars"

app = Flask(__name__)

def verify_signature(secret, body, sig_hex):
    calc = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(calc, sig_hex or "")

@app.route("/api/distributor-events", methods=["POST"])
def distributor_events():
    raw = request.get_data()
    sig = request.headers.get("X-Signature")
    if not verify_signature(SHARED_SECRET, raw, sig):
        return jsonify({"status":"error","message":"bad signature"}), 401

    evt = request.get_json(force=True)
    print("[OK EVENT]", evt["type"], evt["data"]["no_resi"], "=>", evt["data"]["new_status"])
    return jsonify({"status":"ok"}), 200

if __name__ == "__main__":
    app.run(port=8080, debug=True)
