#!/bin/sh
# Makes a throw-away CA, a server certificate for 127.0.0.1/localhost and a client certificate with CN=app-0007, for the TLS checks.
# Output directory: the first argument. Nothing here is a secret; do not use these files for anything else.
set -eu
D=${1:?output directory}
mkdir -p "$D"
cd "$D"
openssl req -x509 -newkey rsa:2048 -nodes -keyout ca-key.pem -out ca.pem -days 30 -subj "/CN=dm-test-ca" 2>/dev/null
cat > server.ext <<EOF
subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
EOF
openssl req -newkey rsa:2048 -nodes -keyout server-key.pem -out server.csr -subj "/CN=localhost" 2>/dev/null
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -out server.pem -days 30 -extfile server.ext 2>/dev/null
cat > client.ext <<EOF
extendedKeyUsage=clientAuth
EOF
openssl req -newkey rsa:2048 -nodes -keyout client-key.pem -out client.csr -subj "/CN=app-0007" 2>/dev/null
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -out client-cert.pem -days 30 -extfile client.ext 2>/dev/null
# drivers want certificate and key in one file
cat client-cert.pem client-key.pem > client.pem
openssl pkcs12 -export -in client-cert.pem -inkey client-key.pem -out client.p12 -passout pass:changeit 2>/dev/null  # for the Java driver
chmod 600 *-key.pem client.pem client.p12
rm -f server.csr client.csr server.ext client.ext
echo "certificates in $D"
