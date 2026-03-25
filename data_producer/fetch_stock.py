import yfinance as yf
import time
import json
from datetime import datetime

def fetch_price(ticker_symbol):
    """從 Yahoo Finance 獲取最新股價"""
    ticker = yf.Ticker(ticker_symbol)
    # 獲取當天以 1 分鐘為間隔的資料
    data = ticker.history(period="1d", interval="1m")
    
    if not data.empty:
        # 攞最後一筆（最新）嘅收盤價
        latest_price = data['Close'].iloc[-1]
        return round(latest_price, 2)
    return None

if __name__ == "__main__":
    # 測試目標：蘋果公司 (你可以換成 TSLA, MSFT, 或 2330.TW 等)
    target_stock = "AAPL" 
    print(f"🚀 開始模擬即時抓取 {target_stock} 股價... (按 Ctrl+C 停止)")

    try:
        # 模擬資料流：每 5 秒抓取一次
        while True:
            price = fetch_price(target_stock)
            current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            
            # 提早將資料包裝成 JSON 格式，為之後推上 Kafka 做準備
            record = {
                "symbol": target_stock,
                "price": price,
                "timestamp": current_time
            }
            
            print(f"[{current_time}] 成功獲取資料: {json.dumps(record)}")
            time.sleep(5) # 暫停 5 秒
            
    except KeyboardInterrupt:
        print("\n🛑 已停止抓取資料。")