#!/bin/bash
# Generate self-signed certificates for development use with TDGPT

set -e

FORCE=0
case "${1:-}" in
    -f|--force) FORCE=1 ;;
    "") ;;
    *)
        echo "Usage: $0 [--force]" >&2
        exit 2
        ;;
esac

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
CERTS_DIR="${PROJECT_ROOT}/tests/fixtures/certs"

echo "Generating self-signed certificates for TDGPT development..."
echo "Certificates will be stored in: $CERTS_DIR"

# Create certificates directory
mkdir -p "$CERTS_DIR"

# Certificate and key file paths
CERT_FILE="$CERTS_DIR/server.crt"
KEY_FILE="$CERTS_DIR/server.key"

# Check if openssl is available
if ! command -v openssl &> /dev/null; then
    echo "Error: openssl is not installed or not in PATH"
    echo "Please install OpenSSL to generate certificates:"
    echo "  Ubuntu/Debian: sudo apt-get install openssl"
    echo "  CentOS/RHEL: sudo yum install openssl"
    echo "  macOS: brew install openssl"
    exit 1
fi

# Replacing a pair that a running server already loaded breaks its clients, so
# ask before touching existing files. Without --force and without a terminal
# (e.g. CI), refuse instead of guessing.
if [[ -e "$CERT_FILE" || -e "$KEY_FILE" ]]; then
    if [[ "$FORCE" -eq 1 ]]; then
        echo "Overwriting existing certificate and key (--force)."
    elif [[ -t 0 ]]; then
        read -r -p "Certificate or key already exists in $CERTS_DIR. Overwrite? [y/N] " answer || {
            echo "Aborted; existing files left untouched."
            exit 0
        }
        case "$answer" in
            [yY]|[yY][eE][sS]) ;;
            *)
                echo "Aborted; existing files left untouched."
                exit 0
                ;;
        esac
    else
        echo "Error: $CERT_FILE or $KEY_FILE already exists." >&2
        echo "Re-run with --force to overwrite it." >&2
        exit 1
    fi
fi

# Generate self-signed certificate valid for 365 days
echo "Generating RSA 2048-bit key and self-signed certificate..."

# Modern TLS clients (OpenSSL 3.x, Python's ssl module, recent curl) verify the
# hostname against subjectAltName and ignore CN, so the SANs below are required.
# A config file is used instead of -addext so OpenSSL 1.0.2 (e.g. CentOS 7) also works.
SAN_CONFIG="$(mktemp)"
TMP_CERT="$(mktemp "${CERTS_DIR}/.server.crt.XXXXXX")"
TMP_KEY="$(mktemp "${CERTS_DIR}/.server.key.XXXXXX")"
cleanup() { rm -f "$SAN_CONFIG" "$TMP_CERT" "$TMP_KEY"; }
trap cleanup EXIT
cat > "$SAN_CONFIG" <<'EOF'
[req]
distinguished_name = dn
[dn]
[v3_req]
subjectAltName = @alt_names
[alt_names]
DNS.1 = localhost
IP.1 = 127.0.0.1
EOF

openssl req -x509 -newkey rsa:2048 \
    -keyout "$TMP_KEY" \
    -out "$TMP_CERT" \
    -days 365 \
    -nodes \
    -config "$SAN_CONFIG" \
    -extensions v3_req \
    -subj "/CN=localhost/O=TDGPT/C=US"

# Rename into place only after OpenSSL succeeded, so an interrupted run cannot
# leave a truncated certificate or key behind.
chmod 600 "$TMP_KEY"
chmod 644 "$TMP_CERT"
mv -f "$TMP_KEY" "$KEY_FILE"
mv -f "$TMP_CERT" "$CERT_FILE"

echo ""
echo "✓ Certificate generation completed successfully!"
echo ""
echo "Certificate details:"
echo "  Certificate: $CERT_FILE"
echo "  Private Key: $KEY_FILE"
echo ""
echo "Certificate expires in 365 days."
echo ""
echo "Re-run with --force to replace these certificates."
echo ""
echo "To use these certificates with TDGPT:"
echo ""
echo "1. Development mode (direct execution):"
echo "   python lib/app.py \\"
echo "     --tls \\"
echo "     --tls-cert '$CERT_FILE' \\"
echo "     --tls-key '$KEY_FILE'"
echo ""
echo "2. Configuration file mode:"
echo "   Edit cfg/taosanode.config.py and set:"
echo "     tls_enabled = True"
echo "     tls_cert_file = '$CERT_FILE'"
echo "     tls_key_file = '$KEY_FILE'"
echo ""
echo "3. Gunicorn:"
echo "   gunicorn -c cfg/taosanode.config.py lib.app:app"
echo ""
echo "4. Test with curl (ignore self-signed cert warning):"
echo "   curl -k https://localhost:6035/status"
echo ""
