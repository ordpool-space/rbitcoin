Fixed
- **An Esplora test of the API log runs on macOS.** Its unix socket path was
  longer than macOS allows, so
  `esplora_api_log_records_peer_and_caps_long_path` failed there every time.
