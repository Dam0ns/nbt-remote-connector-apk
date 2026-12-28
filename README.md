# nbt-remote-connector

Lekki przekaźnik SSH (WebSocket + multipleksowanie TCP + flow control) do radia BMW NBT Evo przez aplikację **NBTApps** na Androidzie — bez VPN-ów i bez modyfikowania NBTApps.

## Struktura projektu

- `relay/` — kod w Go:
  - `cmd/relay-server` — serwer przekaźnikowy (1 statyczna binarka na Debian)
  - `cmd/relay-client` — klient PC (`nbt-relay-client.exe` na Windowsa)
  - `cmd/mock-phone` — symulator telefonu do testów na biurku (ze sztucznym spowolnieniem `--throttle-kbps`)
  - `internal/protocol` — protokół ramkowy (`OPEN`, `OPEN_OK`, `DATA`, `WINDOW_UPDATE`, `EOF`, `CLOSE`, `PING`, `PONG`) z kontrolą przepływu (okno `64 KB`, max ramka `16 KB`)
  - `deploy/` — przykładowa konfiguracja Nginx + systemd dla Debiana z DuckDNS
- `android/` — aplikacja Android w Kotlinie (ekran konfiguracji, self-test `127.0.0.1:<port>`, kod sesji, `ForegroundService`, `WakeLock`, auto-stop 30 min, `NetworkSelector` pod LTE/5G obok Wi-Fi auta bez internetu)
- `.github/workflows/build.yml` — automatyczna budowa **gotowego APK** oraz binarek Go w chmurze

## Najszybszy sposób na gotowe APK (bez Android Studio!)

1. Wrzuć repozytorium na GitHub (prywatne lub publiczne).
2. Wejdź w zakładkę **Actions** → uruchom workflow **Build Relay & Android APK** (lub zrób `git push` na `main`).
3. Po ok. 2 minutach pobierz z **Artifacts**:
   - `nbt-remote-connector-apk` → gotowy `app-debug.apk` (wgraj na telefon i zainstaluj)
   - `nbt-relay-binaries` → `nbt-relay-server` (Debian), `nbt-relay-client.exe` (Windows) i `nbt-mock-phone`

Format JSON do przycisku **„Wklej konfigurację JSON ze schowka”** w aplikacji Android:

```json
{"url":"wss://TWOJA-DOMENA.duckdns.org","token":"TWOJ_SEKRET","port":2222}
```

## Test lokalny na biurku (Etap 1)

Wymaga Go 1.22+:

```bash
cd relay
go mod tidy
go test -v -race ./...
```

Budowa binarek (na Linuxie/Debianie):

```bash
# Serwer na Debiana (amd64)
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o nbt-relay-server ./cmd/relay-server

# Klient na Windowsa (amd64)
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -o nbt-relay-client.exe ./cmd/relay-client

# Symulator telefonu do testów
go build -o nbt-mock-phone ./cmd/mock-phone
```

Szybki test w 3 terminalach (na `localhost`):

```bash
# Terminal 1 — relay
./nbt-relay-server --listen 127.0.0.1:8080 --token moj-sekret

# Terminal 2 — atrapa telefonu (symuluje wolny Bluetooth 50 KB/s do portu 2222)
./nbt-mock-phone --server ws://127.0.0.1:8080 --token moj-sekret --port 2222 --throttle-kbps 50

# Terminal 3 — klient PC (wpisz 6-cyfrowy kod z terminala 2)
./nbt-relay-client.exe --server ws://127.0.0.1:8080 --token moj-sekret --code 482-917 --listen 127.0.0.1:2223
```

## Wdrożenie na Debianie + Nginx + DuckDNS

Gotowe szablony znajdują się w [`relay/deploy/`](relay/deploy/):
- `nginx-nbt-relay.conf` — reverse proxy dla `/ws/` (długie timeouty, `proxy_buffering off`, `access_log off`) i `/healthz`
- `nbt-relay.service` — usługa systemd (hardening + automatyczny restart)
- `env.example` — plik z `NBT_RELAY_TOKEN` (wygeneruj przez `openssl rand -hex 32`)
