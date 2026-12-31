consul watch -type=services env\ \|\ grep\ \^CONSUL_INDEX\ \|\ sed\ \"s/\[0-9\]\[0-9\]\*/N/\"
