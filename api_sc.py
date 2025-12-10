"""
Асинхронное приложение для сбора данных с нескольких API
Использует: asyncio, aiohttp, aiofiles
"""

import asyncio
import aiohttp
import aiofiles
import os
import json
from datetime import datetime
from typing import Dict, Any, Optional

class DataCollectorApp:
    """Класс асинхронного приложения для сбора данных с API"""
    
    def __init__(self):
        # Инициализация URL API
        self.api_urls = {
            'cat_fact': 'https://catfact.ninja/fact',
            'weather': 'https://api.open-meteo.com/v1/forecast?latitude=51.51&longitude=-0.13&current_weather=true',
            'random_user': 'https://randomuser.me/api/'
        }
        
        # Таймаут для запросов (в секундах)
        self.timeout = aiohttp.ClientTimeout(total=5)
        
        # Файл для логирования ошибок
        self.log_file = 'api_errors.log'
        
    async def clear_console(self) -> None:
        """Очистка консоли (кросс-платформенный способ)"""
        os.system('cls' if os.name == 'nt' else 'clear')
    
    async def log_error(self, api_name: str, error: str) -> None:
        """Асинхронное логирование ошибок в файл"""
        try:
            async with aiofiles.open(self.log_file, mode='a', encoding='utf-8') as f:
                timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                await f.write(f"[{timestamp}] {api_name}: {error}\n")
        except Exception as e:
            print(f"Ошибка при логировании: {e}")
    
    async def fetch_data(self, session: aiohttp.ClientSession, 
                        url: str, api_name: str) -> Optional[Dict[str, Any]]:
        """
        Асинхронное получение данных с API с обработкой ошибок
        
        Args:
            session: Клиентская сессия aiohttp
            url: URL API для запроса
            api_name: Имя API для логирования
            
        Returns:
            Словарь с данными или None в случае ошибки
        """
        try:
            # Выполнение GET-запроса с таймаутом
            async with session.get(url, timeout=self.timeout) as response:
                if response.status == 200:
                    # Парсинг JSON ответа
                    data = await response.json()
                    return data
                else:
                    error_msg = f"HTTP ошибка: {response.status}"
                    await self.log_error(api_name, error_msg)
                    return None
                    
        except asyncio.TimeoutError:
            error_msg = "Таймаут запроса (5 секунд)"
            await self.log_error(api_name, error_msg)
            return None
            
        except aiohttp.ClientError as e:
            error_msg = f"Ошибка клиента: {str(e)}"
            await self.log_error(api_name, error_msg)
            return None
            
        except json.JSONDecodeError as e:
            error_msg = f"Ошибка парсинга JSON: {str(e)}"
            await self.log_error(api_name, error_msg)
            return None
            
        except Exception as e:
            error_msg = f"Неожиданная ошибка: {str(e)}"
            await self.log_error(api_name, error_msg)
            return None
    
    async def fetch_cat_fact(self, session: aiohttp.ClientSession) -> str:
        """Получение случайного факта о котах"""
        data = await self.fetch_data(session, self.api_urls['cat_fact'], 'cat_fact')
        if data and 'fact' in data:
            return data['fact']
        return "Не удалось получить факт о котах"
    
    async def fetch_weather(self, session: aiohttp.ClientSession) -> str:
        """Получение данных о погоде в Лондоне"""
        data = await self.fetch_data(session, self.api_urls['weather'], 'weather')
        if data and 'current_weather' in data:
            weather = data['current_weather']
            temperature = weather.get('temperature', 'N/A')
            windspeed = weather.get('windspeed', 'N/A')
            weather_code = weather.get('weathercode', 'N/A')
            return f"Температура: {temperature}°C, Ветер: {windspeed} км/ч, Код погоды: {weather_code}"
        return "Не удалось получить данные о погоде"
    
    async def fetch_random_user(self, session: aiohttp.ClientSession) -> str:
        """Получение данных случайного пользователя"""
        data = await self.fetch_data(session, self.api_urls['random_user'], 'random_user')
        if data and 'results' in data and len(data['results']) > 0:
            user = data['results'][0]
            name = user.get('name', {})
            first_name = name.get('first', 'N/A')
            last_name = name.get('last', 'N/A')
            country = user.get('location', {}).get('country', 'N/A')
            return f"{first_name} {last_name}, {country}"
        return "Не удалось получить данные пользователя"
    
    async def update_and_display_data(self) -> None:
        """Основная функция сбора и отображения данных"""
        # Очистка консоли
        await self.clear_console()
        
        # Создание HTTP-сессии
        async with aiohttp.ClientSession() as session:
            # Создание задач для параллельного выполнения запросов
            tasks = [
                self.fetch_cat_fact(session),
                self.fetch_weather(session),
                self.fetch_random_user(session)
            ]
            
            # асинхронн выполнение всех запросов
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # Обработка результатов
            cat_fact, weather, random_user = results
            
            # Преобразование исключений в строки ошибок
            if isinstance(cat_fact, Exception):
                cat_fact = f"Ошибка: {str(cat_fact)}"
            if isinstance(weather, Exception):
                weather = f"Ошибка: {str(weather)}"
            if isinstance(random_user, Exception):
                random_user = f"Ошибка: {str(random_user)}"
        
        # Получение текущего времени
        current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        # Вывод данных в консоль
        print("=" * 60)
        print(f"ДАННЫЕ С API - {current_time}")
        print("=" * 60)
        print("\n1. СЛУЧАЙНЫЙ ФАКТ О КОТАХ:")
        print(f"   {cat_fact}")
        
        print("\n2. ПОГОДА В ЛОНДОНЕ:")
        print(f"   {weather}")
        
        print("\n3. СЛУЧАЙНЫЙ ПОЛЬЗОВАТЕЛЬ:")
        print(f"   {random_user}")
        
        print("\n" + "=" * 60)
        print(f"Следующее обновление через 10 секунд...")
        print("Для остановки нажмите Ctrl+C")
        print("=" * 60)
    
    async def run(self) -> None:
        """
        Основной цикл приложения
        Выполняет сбор данных каждые 10 секунд
        """
        print("Запуск приложения для сбора данных с API...")
        print("Для остановки нажмите Ctrl+C\n")
        
        try:
            # Бесконечный цикл сбора данных
            while True:
                # Сбор и отображение данных
                await self.update_and_display_data()
                
                # Пауза 10 секунд перед следующим обновлением
                await asyncio.sleep(10)
                
        except KeyboardInterrupt:
            # Корректная обработка прерывания пользователем (Ctrl+C)
            print("\n\nПриложение остановлено пользователем")
            print("Все ошибки записаны в файл:", self.log_file)
            
        except Exception as e:
            # Обработка неожиданных ошибок
            print(f"\nКритическая ошибка: {e}")
            await self.log_error('application', f"Критическая ошибка: {str(e)}")

async def main() -> None:
    """
    Точка входа в приложение
    """
    # Создание и запуск приложения
    app = DataCollectorApp()
    await app.run()

if __name__ == "__main__":
    # Запуск асинхронного приложения
    asyncio.run(main())