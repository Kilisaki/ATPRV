import asyncio
import aiohttp
import aiofiles
from urllib.parse import urlparse, urljoin
from typing import Set, List, Optional
import logging
from datetime import datetime
import os

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class AsyncWebCrawler:
    def __init__(
        self,
        start_url: str,
        max_depth: int = 3,
        max_concurrent: int = 10,
        delay: float = 1.0,
        same_domain_only: bool = True
    ):
        self.start_url = start_url
        self.max_depth = max_depth
        self.max_concurrent = max_concurrent
        self.delay = delay
        self.same_domain_only = same_domain_only
        
        self.visited: Set[str] = set()
        parsed_url = urlparse(start_url)
        self.base_domain = parsed_url.netloc
        self.base_scheme = parsed_url.scheme
        
        # Семафор для ограничения одновременных запросов
        self.semaphore = asyncio.Semaphore(max_concurrent)
        
        # Очередь для обработки URL: (url, depth)
        self.queue = asyncio.Queue()
        
        # Папка для сохранения результатов
        self.output_dir = "crawled_pages"
        os.makedirs(self.output_dir, exist_ok=True)
    
    def get_session_headers(self) -> dict:
        """Возвращает заголовки для имитации реального браузера"""
        return {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
            'Accept-Language': 'ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7',
            'Accept-Encoding': 'gzip, deflate, br',
            'Connection': 'keep-alive',
            'Upgrade-Insecure-Requests': '1',
            'Sec-Fetch-Dest': 'document',
            'Sec-Fetch-Mode': 'navigate',
            'Sec-Fetch-Site': 'same-origin',
            'Cache-Control': 'max-age=0',
        }
    
    async def fetch_page(self, session: aiohttp.ClientSession, url: str) -> Optional[str]:
        """Асинхронная загрузка страницы"""
        try:
            async with self.semaphore:
                await asyncio.sleep(self.delay)  # Задержка между запросами
                
                async with session.get(
                    url, 
                    timeout=aiohttp.ClientTimeout(total=30),
                    allow_redirects=True,
                    ssl=False  # Иногда помогает с проблемами SSL
                ) as response:
                    if response.status == 200:
                        content = await response.text()
                        logger.info(f"Успешно загружено: {url}")
                        return content
                    elif response.status == 403:
                        logger.error(f"Доступ запрещен (403) для {url}")
                        logger.info(f"Заголовки ответа: {dict(response.headers)}")
                    elif response.status == 404:
                        logger.warning(f"Страница не найдена (404) для {url}")
                    elif response.status == 429:
                        logger.error(f"Слишком много запросов (429) для {url}")
                        # Ждем перед повторной попыткой
                        await asyncio.sleep(5)
                    else:
                        logger.warning(f"HTTP {response.status} для {url}")
                    return None
                        
        except asyncio.TimeoutError:
            logger.error(f"Таймаут для {url}")
        except aiohttp.ClientError as e:
            logger.error(f"Ошибка клиента для {url}: {e}")
        except Exception as e:
            logger.error(f"Неожиданная ошибка для {url}: {e}")
        
        return None
    
    async def save_page(self, url: str, content: str):
        """Сохранение содержимого страницы в файл"""
        try:
            # Создаем безопасное имя файла из URL
            parsed = urlparse(url)
            path_parts = parsed.path.strip('/').split('/') if parsed.path else []
            filename = "_".join(path_parts) or 'index'
            
            if not filename.endswith('.html'):
                filename += '.html'
            
            # Убираем недопустимые символы и ограничиваем длину
            filename = "".join(c for c in filename if c.isalnum() or c in '._-')
            filename = filename[:100]  # Ограничиваем длину имени файла
            
            filepath = os.path.join(self.output_dir, filename)
            
            # Добавляем мета-информацию о URL в начало файла
            metadata = f"<!-- URL: {url} -->\n<!-- Crawled: {datetime.now()} -->\n\n"
            content_with_meta = metadata + content
            
            async with aiofiles.open(filepath, 'w', encoding='utf-8') as f:
                await f.write(content_with_meta)
            
            logger.info(f"Сохранено: {filename}")
            
        except Exception as e:
            logger.error(f"Ошибка сохранения {url}: {e}")
    
    def extract_links(self, html: str, base_url: str) -> List[str]:
        """Извлечение всех ссылок со страницы"""
        try:
            from bs4 import BeautifulSoup
            
            soup = BeautifulSoup(html, 'html.parser')
            links = []
            
            for link in soup.find_all('a', href=True):
                href = link['href'].strip()
                
                # Пропускаем не-HTTP ссылки
                if href.startswith('#') or href.startswith('javascript:') or href.startswith('mailto:'):
                    continue
                
                # Преобразуем относительные ссылки в абсолютные
                absolute_url = urljoin(base_url, href)
                
                # Нормализуем URL
                parsed = urlparse(absolute_url)
                
                # Пропускаем ссылки без схемы или без домена
                if not parsed.scheme or not parsed.netloc:
                    continue
                
                # Убираем фрагменты (#) из URL
                normalized_url = parsed._replace(fragment="").geturl()
                
                # Проверяем домен, если требуется
                if self.same_domain_only:
                    if parsed.netloc != self.base_domain:
                        logger.debug(f"Пропущена внешняя ссылка: {normalized_url}")
                        continue
                
                # Проверяем, что это HTTP/HTTPS ссылка
                if parsed.scheme not in ('http', 'https'):
                    continue
                
                # Добавляем только уникальные ссылки
                if normalized_url not in links:
                    links.append(normalized_url)
            
            return links
            
        except Exception as e:
            logger.error(f"Ошибка извлечения ссылок: {e}")
            return []
    
    async def process_url(self, session: aiohttp.ClientSession, url: str, depth: int):
        """Обработка одного URL"""
        # Пропускаем уже посещенные URL или превышающие глубину
        if url in self.visited:
            return
        
        if depth > self.max_depth:
            logger.debug(f"Пропущено из-за глубины ({depth} > {self.max_depth}): {url}")
            return
        
        self.visited.add(url)
        logger.info(f"Обработка [{depth}/{self.max_depth}]: {url}")
        
        # Загружаем страницу
        html = await self.fetch_page(session, url)
        if not html:
            return
        
        # Сохраняем содержимое
        await self.save_page(url, html)
        
        # Если не достигли максимальной глубины, извлекаем ссылки
        if depth < self.max_depth:
            links = self.extract_links(html, url)
            
            for link in links:
                if link not in self.visited:
                    await self.queue.put((link, depth + 1))
                    logger.debug(f"Добавлено в очередь: {link} (глубина: {depth + 1})")
    
    async def worker(self, session: aiohttp.ClientSession, worker_id: int):
        """Рабочий процесс для обработки URL из очереди"""
        logger.debug(f"Рабочий процесс {worker_id} запущен")
        
        while True:
            try:
                # Ждем с таймаутом, чтобы можно было выйти из цикла
                try:
                    url, depth = await asyncio.wait_for(self.queue.get(), timeout=5.0)
                except asyncio.TimeoutError:
                    # Если очередь пуста более 5 секунд, выходим
                    logger.debug(f"Рабочий процесс {worker_id}: очередь пуста")
                    break
                
                await self.process_url(session, url, depth)
                self.queue.task_done()
                
            except asyncio.CancelledError:
                logger.debug(f"Рабочий процесс {worker_id} отменен")
                break
            except Exception as e:
                logger.error(f"Ошибка в рабочем процессе {worker_id}: {e}")
                if not self.queue.empty():
                    self.queue.task_done()
    
    async def crawl(self):
        """Основной метод краулера"""
        logger.info("=" * 50)
        logger.info(f"Запуск краулера для: {self.start_url}")
        logger.info(f"Макс. глубина: {self.max_depth}")
        logger.info(f"Макс. одновременных запросов: {self.max_concurrent}")
        logger.info(f"Задержка между запросами: {self.delay} сек")
        logger.info(f"Только тот же домен: {self.same_domain_only}")
        logger.info("=" * 50)
        
        # Добавляем начальный URL в очередь
        await self.queue.put((self.start_url, 0))
        
        # Настройки для обхода блокировок
        connector = aiohttp.TCPConnector(
            limit=0,
            force_close=True,
            enable_cleanup_closed=True,
            ssl=False
        )
        
        async with aiohttp.ClientSession(
            connector=connector,
            headers=self.get_session_headers(),
            timeout=aiohttp.ClientTimeout(total=60)
        ) as session:
            
            # Создаем рабочие процессы
            workers = [
                asyncio.create_task(self.worker(session, i))
                for i in range(self.max_concurrent)
            ]
            
            # Ждем завершения очереди
            try:
                await self.queue.join()
            except KeyboardInterrupt:
                logger.info("Получен сигнал прерывания...")
            
            # Отменяем рабочие процессы
            for worker in workers:
                worker.cancel()
            
            # Ждем завершения отмены
            await asyncio.gather(*workers, return_exceptions=True)
        
        logger.info("=" * 50)
        logger.info(f"Краулер завершил работу")
        logger.info(f"Обработано страниц: {len(self.visited)}")
        
        # Выводим список посещенных страниц
        if self.visited:
            logger.info("Посещенные страницы:")
            for url in sorted(self.visited):
                logger.info(f"  - {url}")
        logger.info("=" * 50)


async def main():
    """Основная функция"""
    # Настройки краулера
    start_url = "https://azbyka.ru/forum/"
    
    # Альтернативный начальный URL (иногда работает лучше)
    # start_url = "https://ru.wikipedia.org/wiki/Википедия:Заглавная_страница"
    
    crawler = AsyncWebCrawler(
        start_url=start_url,
        max_depth=1,  # Начните с глубины 1 для тестирования
        max_concurrent=3,  # Уменьшите для начала
        delay=2.0,  # Увеличьте задержку
        same_domain_only=True
    )
    
    try:
        await crawler.crawl()
    except KeyboardInterrupt:
        logger.info("Прервано пользователем")
    except Exception as e:
        logger.error(f"Критическая ошибка: {e}")


if __name__ == "__main__":
    # Проверка зависимостей
    try:
        import aiohttp
        import aiofiles
        from bs4 import BeautifulSoup
    except ImportError as e:
        print(f"Ошибка: Не установлены необходимые библиотеки.")
        print(f"Установите: pip install aiohttp aiofiles beautifulsoup4")
        exit(1)
    
    # Запуск
    asyncio.run(main())