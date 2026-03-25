import yfinance as yf
import time
import json
from datetime import datetime
from kafka import KafkaProducer

# ==========================================
# 1. 設定 Kafka 生產者 (連接輸送帶)
# ==========================================
try:
    # 連接本地端嘅 Kafka (Port 9092)，並設定將資料自動轉成 JSON 格式
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    print("✅ 成功連接 Kafka 輸送帶！")
except Exception as e:
    print("⚠️ 錯誤：連唔到 Kafka！請確保你已經行咗 `docker-compose up -d`")
    producer = None

# ==========================================
# 2. 抓取資料函數
# ==========================================
def fetch_price(ticker_symbol):
    """從 Yahoo Finance 獲取最新價格"""
    ticker = yf.Ticker(ticker_symbol)
    data = ticker.history(period="1d", interval="1m")
    if not data.empty:
        return round(data['Close'].iloc[-1], 2)
    return None

# ==========================================
# 3. 主程式：同時抓取股票與區塊鏈數據
# ==========================================
if __name__ == "__main__":
    stock_target = "AAPL"      # 蘋果股票
    crypto_target = "BTC-USD"  # 比特幣 (Blockchain 數據)
    
    # 我哋將資料分開兩條「主題 (Topic)」輸送帶
    stock_topic = "stock_data"
    crypto_topic = "crypto_data"

    print(f"🚀 開始即時抓取 {stock_target} 同 {crypto_target} 數據並推上 Kafka... (按 Ctrl+C 停止)")

    try:
        while True:
            current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            
            # --- 處理股票 ---
            stock_price = fetch_price(stock_target)
            if stock_price:
                stock_record = {"symbol": stock_target, "price": stock_price, "timestamp": current_time, "type": "stock"}
                if producer:
                    producer.send(stock_topic, stock_record) # 推上 Kafka
                print(f"[📤 推送至 {stock_topic}] {stock_record}")

            # --- 處理區塊鏈 (Bitcoin) ---
            crypto_price = fetch_price(crypto_target)
            if crypto_price:
                crypto_record = {"symbol": crypto_target, "price": crypto_price, "timestamp": current_time, "type": "crypto"}
                if producer:
                    producer.send(crypto_topic, crypto_record) # 推上 Kafka
                print(f"[📤 推送至 {crypto_topic}] {crypto_record}")
            
            # 強制將資料推出去，唔好塞車
            if producer:
                producer.flush() 

            print("-" * 50)
            time.sleep(5) # 暫停 5 秒
            
    except KeyboardInterrupt:
        print("\n🛑 已停止抓取資料。")
        if producer:
            producer.close()