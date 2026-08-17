# check_bingx_symbols.py
import httpx
import asyncio

async def check_bingx():
    url = "https://open-api.bingx.com/openApi/swap/v2/quote/contracts"
    async with httpx.AsyncClient() as client:
        resp = await client.get(url)
        data = resp.json()
        
        usdt_symbols = []
        for item in data.get("data", []):
            if item.get("currency") == "USDT":
                symbol = item.get("symbol", "")
                # Преобразуем BTC-USD → BTCUSDT
                if "-" in symbol:
                    base, quote = symbol.split("-")
                    usdt_symbols.append(f"{base}{quote}")
        
        print(f"Всего USDT-символов на BingX: {len(usdt_symbols)}")
        print(f"Первые 20: {usdt_symbols[:20]}")
        
        # Проверяем, какие из ваших 973 символов реально существуют
        your_symbols = ["BTCUSDT", "ETHUSDT", "LINKUSDT", "BCHUSDT", "ADAUSDT"]  # и т.д.
        existing = [s for s in your_symbols if s in usdt_symbols]
        print(f"Из ваших тестовых символов существуют: {existing}")

asyncio.run(check_bingx())