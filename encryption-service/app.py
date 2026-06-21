from flask import Flask
from cryptography.hazmat.primitives import serialization
import os

app = Flask(__name__)

# ── Load RSA Keys once ───────────────────────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
KEYS_DIR = os.path.join(BASE_DIR, "apikeys")

with open(os.path.join(KEYS_DIR, "public_key.pem"), "rb") as f:
    PUBLIC_KEY = serialization.load_pem_public_key(f.read())

with open(os.path.join(KEYS_DIR, "private_key.pem"), "rb") as f:
    PRIVATE_KEY = serialization.load_pem_private_key(
        f.read(), password=None)

# ── Register Blueprints (like @RestController) ───
from routes.encrypt_routes import encrypt_bp
from routes.decrypt_routes import decrypt_bp
from routes.health_route import health_bp

app.register_blueprint(encrypt_bp)   # /encrypt
app.register_blueprint(decrypt_bp)   # /decrypt
app.register_blueprint(health_bp)    # /health, /test

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)