from flask import Blueprint, request, jsonify
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.backends import default_backend
import base64

from logs.logger import get_logger

logger = get_logger(__name__)

decrypt_bp = Blueprint('decrypt', __name__)

@decrypt_bp.route("/decrypt", methods=["POST"])
def decrypt():
    try:
        data = request.get_json()
        encrypted_chunk = base64.b64decode(data["encrypted_chunk"])
        encrypted_aes_key = base64.b64decode(data["encrypted_aes_key"])
        iv = base64.b64decode(data["iv"])
        fileId = data["fileId"]

        from app import PRIVATE_KEY
        aes_key = PRIVATE_KEY.decrypt(
            encrypted_aes_key,
            padding.OAEP(
                mgf=padding.MGF1(algorithm=hashes.SHA256()),
                algorithm=hashes.SHA256(),
                label=None
            )
        )

        cipher = Cipher(algorithms.AES(aes_key), modes.CBC(iv),
                        backend=default_backend())
        decrypted_padded = cipher.decryptor().update(encrypted_chunk)

        pad_length = decrypted_padded[-1]
        decrypted_chunk = decrypted_padded[:-pad_length]

        logger.info(f"Decryption successful for fileId={fileId}")

        return jsonify({
            "decrypted_chunk": base64.b64encode(decrypted_chunk).decode(),
            "status": "success"
        })

    except Exception as e:
        logger.error(f"Decryption failed for fileId={fileId}, error= {e}", exc_info=True)
        return jsonify({"error": str(e), "status": "failed"}), 500