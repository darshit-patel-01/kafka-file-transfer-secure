from flask import Blueprint, jsonify
from logs.logger import get_logger
health_bp = Blueprint('health', __name__)

logger = get_logger(__name__)
@health_bp.route("/health", methods=["GET"])
def health():
    logger.info("Health check")
    return jsonify({
        "status": "UP",
        "service": "encryption-service",
        "algorithm": "AES-256 + RSA-2048"
    })

@health_bp.route("/test", methods=["GET"])
def test():
    logger.info("Health check")
    return jsonify({
        "status": "UP",
        "message": "Encryption service is working!"
    })