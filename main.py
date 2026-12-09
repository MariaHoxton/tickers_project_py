import asyncio
import requests
import time
import concurrent.futures
import aiofiles
import os
import shutil
import aiohttp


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
        raise ConnectionTimeout()  # поднимаем исключение на уровень выше (в executor_handler)
    except aiohttp.ClientConnectionError:
        print("Нет соединения с сервером")
        raise ConnectionTimeout()
    except asyncio.TimeoutError:
        print("Запрос истёк по времени")
        raise ConnectionTimeout()


async def write_data_into_file(company: str, data: dict) -> None:
    filepath = MOEX_DATA_PATH + company + '.txt'
    formatted_data = [f"{date}\t{close_cost}" for date, close_cost in data.items()]
    joined_data = f"\n".join(formatted_data) + '\n'
    
    async with aiofiles.open(filepath, 'a') as file:
        await file.write(joined_data)
        

def prepare_moex_dir() -> None:
    if os.path.exists(MOEX_DATA_PATH):
        shutil.rmtree(MOEX_DATA_PATH)
    os.mkdir(MOEX_DATA_PATH)


async def handle_one_page(loop, ticker: str, start_value: int, session) -> None:
    # Запрос исторических цен формируется по правилу:
    # получаем данные без лишней информации ?iss.only=history.cursor&iss.meta=off 
    url = f"http://iss.moex.com/iss/history/engines/stock/markets/shares/boards/TQBR/securities/{ticker}.json??iss.only=history&iss.meta=off&start={start_value}"

    try:
        response_result = await send_request(url, session)
    except ConnectionTimeout:
        raise ConnectionTimeout()  # пробрасываем исключение выше (в main)
    
    try:
        i_company_name = response_result['history']['columns'].index('SECID')
        i_column_date = response_result['history']['columns'].index('TRADEDATE')
        i_column_close = response_result['history']['columns'].index('CLOSE')
    except ValueError:
        raise ValueError(f"Ошибка на этапе поиска столбцов в ответе json.")

    # Если в data пусто, то уже все страницы компании (и записи, соответственно) обработаны
    if not response_result['history']['data']:
        return

    filtered_info = dict()
    filtered_info[ticker] = dict()

    # Идем по строчкам data
    for data in response_result['history']['data']:
        date = data[i_column_date]
        close_cost = data[i_column_close]  # Цена закрытия обычно используется как индикатор в качестве анализа исторического движения цены или расчета показателей доходности на большом интервале времени.
        filtered_info[ticker].setdefault(date, close_cost)
            
    files_tasks = [asyncio.create_task(write_data_into_file(company, data)) for company, data in filtered_info.items()]
    await asyncio.gather(*files_tasks)

    # могут быть данные ["TQBR", "2022-01-07", "Сбербанк", "SBER", 0, 0, null, null, null, 293.86, null, null, 0, 291.56, 291.69, 293.86, 16762234201.4, 1951406.1, 16762234201.4, 0, 3, "SUR", null, null]


async def run_tickers_handler(ticker: str, values: list, loop, session):
    while(values[0] < values[1]):
        start_value = values[0]
        try:
            await handle_one_page(loop, ticker, start_value, session)
        except ConnectionTimeout:
            print(f"Слишком долгое ожидание ответа от iss.moex.com")
            return
        except ValueError as err:
            print(f"{err}")
            return
        # записываем новое значение, на следующей итерации будет новый start
        tickers_values[ticker][0] = start_value + values[2]
    


async def main():
    prepare_moex_dir()

    # Подготавливаем соединение:
    headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win6; x64)'}
    conn = aiohttp.TCPConnector(limit=10)
    session = aiohttp.ClientSession(connector=conn, headers=headers)
    
    global tickers_values
    tickers_values = dict()
    tickers_names = [t async for t in gen_get_ticker()]
    urls_tickers = [f"http://iss.moex.com/iss/history/engines/stock/markets/shares/boards/TQBR/securities/{t}.json" for t in tickers_names]
    loop = asyncio.get_running_loop()
    prepare_responses = []
    try:
        for url in urls_tickers:
            temp = await send_request(url, session)
            prepare_responses.append(temp)
    except ConnectionTimeout:
        print(f"Слишком долгое ожидание ответа от iss.moex.com")
        return

    # Собираем данные о количестве записей (н-р, 'SBER': [0, 3452, 100])
    for r in prepare_responses:
        company = r['history']['data'][0][r['history']['columns'].index('SECID')]
        total = r['history.cursor']['data'][0][r['history.cursor']['columns'].index('TOTAL')]
        pagesize = r['history.cursor']['data'][0][r['history.cursor']['columns'].index('PAGESIZE')]
        tickers_values[company] = [0, total, pagesize]

    
    
    # асинхронный вариант:
    tasks = [asyncio.create_task(run_tickers_handler(ticker, values, loop, session)) for ticker, values in tickers_values.items()]
    # return_exceptions=True чтобы один тикер не ломал все остальные
    results = await asyncio.gather(*tasks, return_exceptions=True)
    print(f"{results=}")
    #добавить колбэки, чтобы отследить всё ли сделалось успешно

    await session.close()
    # всего 7 секунд вместо 60 (заменила request и run_in_executor на aiohttp)

if __name__ == "__main__":
    start_time = time.perf_counter()
    asyncio.run(main())
    print(f"Время выполнения: {time.perf_counter() - start_time}")
