from flask import Blueprint, request, jsonify
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.backends import default_backend
import os
import base64
from logs.logger import get_logger
# Like @RestController with prefix
encrypt_bp = Blueprint('encrypt', __name__)

logger = get_logger(__name__)

@encrypt_bp.route("/encrypt", methods=["POST"])
def encrypt():
    try:
        data = request.get_json()
        chunk_bytes = base64.b64decode(data["chunk"])
        fileId = data["fileId"]

        aes_key = os.urandom(32)
        iv = os.urandom(16)

        pad_length = 16 - (len(chunk_bytes) % 16)
        padded_chunk = chunk_bytes + bytes([pad_length] * pad_length)

        cipher = Cipher(algorithms.AES(aes_key), modes.CBC(iv),
                        backend=default_backend())
        encrypted_chunk = cipher.encryptor().update(padded_chunk)

        from app import PUBLIC_KEY
        encrypted_aes_key = PUBLIC_KEY.encrypt(
            aes_key,
            padding.OAEP(
                mgf=padding.MGF1(algorithm=hashes.SHA256()),
                algorithm=hashes.SHA256(),
                label=None
            )
        )
        logger.info(f"Encryption successful for fileid= {fileId}")
        return jsonify({
            "encrypted_chunk": base64.b64encode(encrypted_chunk).decode(),
            "encrypted_aes_key": base64.b64encode(encrypted_aes_key).decode(),
            "iv": base64.b64encode(iv).decode(),
            "status": "success"
        })

    except Exception as e:
        logger.error(f"Error failed for fileId={fileId}, error= {e}", exc_info=True)
        return jsonify({"error": str(e), "status": "failed"}), 500