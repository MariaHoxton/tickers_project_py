import asyncio
#import requests
import time
#import concurrent.futures
#import aiofiles
import os
import shutil
import aiohttp
import csv

class ConnectionTimeout(Exception):
    pass


PATH = 'F:/Маша/ticker project/'
MOEX_DATA_PATH = PATH + 'moex data/'


# 1 part: 2 step (get tickers from file by async gen)
async def gen_get_ticker():
    try:
        with open(PATH + 'tickers.txt', 'r') as tickers_file:
            all_tickers = [line.rstrip() for line in tickers_file.readlines()]
    except Exception as exc:
        print(f'Возникла ошибка при чтении файла: {exc}')
    else:
        for ticker in all_tickers:
            yield ticker


async def send_request(url: str, session):
    try:
        async with session.get(url) as response:
            response.raise_for_status()
            return await response.json()
    except aiohttp.ClientResponseError as err:
        print(f"HTTP ошибка: {err}")
        raise ConnectionTimeout()
    except aiohttp.ClientConnectionError:
        print("Нет соединения с сервером")
        raise ConnectionTimeout()
    except asyncio.TimeoutError:
        print("Запрос истёк по времени")
        raise ConnectionTimeout()

def writing_data(filepath: str, headers: list, data: list):
    with open(filepath, 'w', newline='') as file:
        writer = csv.DictWriter(file, fieldnames=headers, delimiter=';', quoting=csv.QUOTE_NONNUMERIC)
        writer.writeheader()  # заголовки
        writer.writerows(data) 


async def write_data_to_CSV(company: str, data: list) -> None:
    filepath = MOEX_DATA_PATH + company + '.csv'
    headers = [item for item in data[0].keys()]
    
    loop = asyncio.get_running_loop()
    # Без создания пула потоков каждый раз
    await loop.run_in_executor(None, writing_data, filepath, headers, data)
        

def prepare_moex_dir() -> None:
    if os.path.exists(MOEX_DATA_PATH):
        shutil.rmtree(MOEX_DATA_PATH)
    os.mkdir(MOEX_DATA_PATH)


async def handle_one_page(loop, ticker: str, start_value: int, session) -> list:
    # Запрос исторических цен формируется по правилу:
    # получаем данные без лишней информации ?iss.only=history.cursor&iss.meta=off 
    url = f"http://iss.moex.com/iss/history/engines/stock/markets/shares/boards/TQBR/securities/{ticker}.json??iss.only=history&iss.meta=off&start={start_value}"

    #try:
    response_result = await send_request(url, session)
    #except ConnectionTimeout:
        #raise ConnectionTimeout()  # пробрасываем исключение выше
    
    try:
        i_company_name = response_result['history']['columns'].index('SECID')
        i_column_date = response_result['history']['columns'].index('TRADEDATE')
        i_column_close = response_result['history']['columns'].index('CLOSE')
    except ValueError:
        raise ValueError(f"Ошибка на этапе поиска столбцов в ответе json.")

    # Если в data пусто, то уже все страницы компании (и записи, соответственно) обработаны
    if not response_result['history']['data']:
        return []

    one_page_data = list()

    # Идем по строчкам data
    for data in response_result['history']['data']:
        date = data[i_column_date]
        close_cost = data[i_column_close]  # Цена закрытия обычно используется как индикатор в качестве анализа исторического движения цены или расчета показателей доходности на большом интервале времени.
        one_page_data.append({'date': date, 'CLOSE': close_cost})
    # могут быть данные ["TQBR", "2022-01-07", "Сбербанк", "SBER", 0, 0, null, null, null, 293.86, null, null, 0, 291.56, 291.69, 293.86, 16762234201.4, 1951406.1, 16762234201.4, 0, 3, "SUR", null, null]

    return one_page_data



async def run_tickers_handler(ticker: str, values: list, loop, session):
    all_company_data = []

    total = values[1]
    pagesize = values[2]
    pages = (total+ pagesize - 1) // pagesize  # для правильного округления страниц

    # Идем через семафор, чтобы ограничить количество одновременных запросов
    # Замыкание тут или можно вынести отдельно
    semaphore = asyncio.Semaphore(10)
    async def semaphore_handler(start_value):
        async with semaphore:
            try:
                return await handle_one_page(loop, ticker, start_value, session)
            except ConnectionTimeout as err:
                print(f"Error: {ticker} - {err}")
                return None

    semaph_tasks = [semaphore_handler(i * pagesize) for i in range(pages)]  # идем по страницам
    page_results = await asyncio.gather(*semaph_tasks, return_exceptions=True)

    for intermediate_result in page_results:
        if intermediate_result:
            all_company_data.extend(intermediate_result)
    
    # Записываем в файл CSV за один раз для каждого тикера:
    if all_company_data:
        await write_data_to_CSV(ticker, all_company_data)
        

async def main():
    prepare_moex_dir()

    # Подготавливаем соединение:
    headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win6; x64)'}
    conn = aiohttp.TCPConnector(limit=15)
    session = aiohttp.ClientSession(connector=conn, headers=headers)

    #start_time = time.perf_counter()
    global tickers_values
    tickers_values = dict()
    tickers_names = [t async for t in gen_get_ticker()]
    urls_tickers = [f"http://iss.moex.com/iss/history/engines/stock/markets/shares/boards/TQBR/securities/{t}.json" for t in tickers_names]
    loop = asyncio.get_running_loop()
    prepare_responses = []
    try:
        tasks = [send_request(url, session) for url in urls_tickers]
        prepare_responses = await asyncio.gather(*tasks, return_exceptions=True)
    except ConnectionTimeout:
        print(f"Слишком долгое ожидание ответа от iss.moex.com")
        return
    #print(f"Время выполнения подключений к серверу MOEX: {time.perf_counter() - start_time}")
    
    # Собираем данные о количестве записей (н-р, 'SBER': [0, 3452, 100])
    for r in prepare_responses:
        company = r['history']['data'][0][r['history']['columns'].index('SECID')]
        total = r['history.cursor']['data'][0][r['history.cursor']['columns'].index('TOTAL')]
        pagesize = r['history.cursor']['data'][0][r['history.cursor']['columns'].index('PAGESIZE')]
        tickers_values[company] = [0, total, pagesize]

    #start_time = time.perf_counter()
    tasks = [asyncio.create_task(run_tickers_handler(ticker, values, loop, session)) for ticker, values in tickers_values.items()]
    # return_exceptions=True чтобы один тикер не ломал все остальные
    results = await asyncio.gather(*tasks, return_exceptions=True)
    #print(f"{results=}")
    #print(f"Время выполнения handler: {time.perf_counter() - start_time}")
    for res in results:
        if isinstance(res, Exception):
            print(f"Тикер упал с ошибкой {res}")
            
    await session.close()
    

if __name__ == "__main__":
    start_time = time.perf_counter()
    asyncio.run(main())
    print(f"Время выполнения: {time.perf_counter() - start_time}")
