# dbvrq

Persistent local JDBC daemon and query client for dbvr (DBeaver CLI).

## Install

```bash
brew tap 12juice/dbvr
brew install dbvrq
```

## Configure

```bash
mkdir -p ~/.config/dbvr-daemon
cp $(brew --prefix dbvrq)/share/dbvrq/connections.example.json ~/.config/dbvr-daemon/connections.json
chmod 600 ~/.config/dbvr-daemon/connections.json
```

Edit `connections.json` with your JDBC URLs and credentials.

## Run

```bash
brew services start dbvrq
```

## Use

```bash
dbvrq                                   # list datasources
dbvrq -ds my-mysql "SELECT 1"           # query
dbvrq -ds my-mysql -f csv "SELECT 1"    # CSV output
dbvrq -ds my-mysql -f json -l 50 "..."  # JSON output
dbvrq -ds my-mysql -in query.sql        # SQL from file
```

## Features

- Persistent JDBC connection pool (up to 8 connections per datasource)
- Idle connections closed after 5 minutes, connections recycled after 30 minutes
- Automatic reconnect on stale connections
- Query timeout 60s, default row limit 1000
- Local-only HTTP server on 127.0.0.1:8765
