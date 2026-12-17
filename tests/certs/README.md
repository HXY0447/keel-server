# Test certificates

Throwaway material, generated with `openssl` for the TLS tests and the
`examples/https.toml` example. **Not secrets, not trusted by anything**, and
regenerating them is always safe.

| File | Purpose |
|---|---|
| `ca.crt` / `ca.key` | Test CA that signed the server and client certificates |
| `server.crt` / `server.key` | Server certificate: `CN=localhost`, SAN `localhost`, `*.example.test`, `127.0.0.1` |
| `client.crt` / `client.key` | Client certificate for mutual-TLS tests |

Regenerate (from this directory):

```bash
openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -days 3650 \
  -subj "/CN=keel-test-ca" -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign"
openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr -subj "/CN=localhost"
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 3650 \
  -extfile <(printf "subjectAltName=DNS:localhost,DNS:*.example.test,IP:127.0.0.1\nextendedKeyUsage=serverAuth\nbasicConstraints=CA:FALSE")
openssl req -newkey rsa:2048 -nodes -keyout client.key -out client.csr -subj "/CN=keel-test-client"
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt -days 3650 \
  -extfile <(printf "extendedKeyUsage=clientAuth\nbasicConstraints=CA:FALSE")
rm -f *.csr *.srl
```
