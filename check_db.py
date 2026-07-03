import os
from cassandra.cluster import Cluster
from dotenv import load_dotenv

def main():
    load_dotenv()
    hosts = [h.strip() for h in os.getenv("CASSANDRA_HOSTS", "localhost").split(",") if h.strip()]
    port = int(os.getenv("CASSANDRA_PORT", "9042"))
    keyspace = os.getenv("CASSANDRA_KEYSPACE", "market_intel")
    
    print(f"Connecting to Cassandra {hosts}:{port} keyspace={keyspace}...")
    cluster = Cluster(hosts, port=port)
    session = cluster.connect(keyspace)
    
    symbols = ["AAPL", "MSFT", "NVDA", "AMZN", "TSLA"]
    
    print("\n=== LATEST MARKET TICKS PER SYMBOL (ORDER BY DESC) ===")
    for sym in symbols:
        try:
            rows = session.execute(
                "SELECT symbol, event_time, market_price, source FROM market_ticks_by_symbol WHERE symbol = %s ORDER BY event_time DESC LIMIT 3",
                (sym,)
            )
            print(f"\nSymbol: {sym}")
            count = 0
            for r in rows:
                print(f"  Time: {r.event_time} | Price: {r.market_price} | Source: {r.source}")
                count += 1
            if count == 0:
                print("  No data found.")
        except Exception as e:
            print(f"  Error querying {sym}: {e}")

    print("\n=== LATEST NEWS EVENTS PER SYMBOL (ORDER BY DESC) ===")
    for sym in symbols:
        try:
            rows = session.execute(
                "SELECT symbol, event_time, headline, source FROM news_events_by_symbol WHERE symbol = %s ORDER BY event_time DESC LIMIT 3",
                (sym,)
            )
            print(f"\nSymbol: {sym}")
            count = 0
            for r in rows:
                print(f"  Time: {r.event_time} | Headline: {r.headline[:60]}... | Source: {r.source}")
                count += 1
            if count == 0:
                print("  No data found.")
        except Exception as e:
            print(f"  Error querying {sym}: {e}")
            
    cluster.shutdown()

if __name__ == "__main__":
    main()
