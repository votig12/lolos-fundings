now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    for coin in all_coins:
        if not coin:
            continue
        # ...
        if len(venue_map) >= 2:
            # ...
            c.execute('''
                INSERT INTO snapshots (timestamp, coin, oi_usd, spread_apr, long_venue, long_apr, short_venue, short_apr, venue_rates, asset_type)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                now_str,
                coin,
                pair_oi,
                spread,
                long_venue,
                venue_map[long_venue]["apr"],
                short_venue,
                venue_map[short_venue]["apr"],
                json.dumps(venue_map),
                asset_type
            ))

    conn.commit()
    conn.close()
