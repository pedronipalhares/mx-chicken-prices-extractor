import requests
from bs4 import BeautifulSoup
import pandas as pd
from datetime import datetime
import time
import os
import sys
import logging
from pathlib import Path
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import random
import re
import warnings
import concurrent.futures
from functools import lru_cache
import asyncio
import aiohttp
from dotenv import load_dotenv
from import_utils import get_datasets_dir
from extractors import utils
load_dotenv(__import__('pathlib').Path(__file__).resolve().parents[1] / '.env')
DATASETS_DIR = str(get_datasets_dir())

# Offline compatibility.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402
OFFLINE_ENABLED = True

# Suppress InsecureRequestWarning
warnings.filterwarnings('ignore', 'Unverified HTTPS request')

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)


class ChickenPriceScraper:
    def __init__(self, max_retries: int = 5, backoff_factor: float = 1.0, max_workers: int = 4):
        self.base_url_whole = "https://www.economia-sniim.gob.mx/SNIIM-Pecuarios-Nacionales/e_Ent.asp"
        self.base_url_cuts = "https://www.economia-sniim.gob.mx/SNIIM-Pecuarios-Nacionales/e_Pza.asp"
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36',
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
            'Accept-Language': 'en-US,en;q=0.9',
            'Connection': 'keep-alive',
            'Upgrade-Insecure-Requests': '1',
            'sec-ch-ua': '"Chromium";v="136", "Google Chrome";v="136", "Not.A/Brand";v="99"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"Windows"'
        }
        self.max_workers = max_workers
        
        # Setup session with retry strategy
        self.session = requests.Session()
        retry_strategy = Retry(
            total=max_retries,
            backoff_factor=backoff_factor,
            status_forcelist=[500, 502, 503, 504],
            allowed_methods=["GET"]
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        
        # Cache for last day of month calculation
        self.last_day_cache = {}
        
        # Create temp directories
        self.temp_dir_whole = os.path.join('temp', 'mx_chicken_whole')
        self.temp_dir_cuts = os.path.join('temp', 'mx_chicken_cuts')
        os.makedirs(self.temp_dir_whole, exist_ok=True)
        os.makedirs(self.temp_dir_cuts, exist_ok=True)

    def _get_last_day_of_month(self, year: int, month: int) -> int:
        """Get the last day of a given month, with caching."""
        cache_key = f"{year}_{month}"
        if cache_key not in self.last_day_cache:
            next_month = month + 1 if month < 12 else 1
            next_year = year if month < 12 else year + 1
            last_day = (pd.Timestamp(f"{next_year}-{next_month}-01") - pd.Timedelta(days=1)).day
            self.last_day_cache[cache_key] = last_day
        return self.last_day_cache[cache_key]

    def _build_url_whole(self, year: int, month: int) -> str:
        """Build URL for whole chicken prices for the specific month and year."""
        # Get the last day of the month (using cache)
        last_day = self._get_last_day_of_month(year, month)
        
        params = {
            'prod': 'P01',
            'origen': '0',
            'destino': 'DFCDB',
            'del': '01',
            'al': str(last_day),
            'mes': str(month).zfill(2),
            'anio': str(year),
            'RegPag': '1000',
            'x': '44',
            'y': '19'
        }
        query_string = '&'.join([f"{k}={v}" for k, v in params.items()])
        return f"{self.base_url_whole}?{query_string}"
    
    def _build_url_cuts(self, year: int, month: int) -> str:
        """Build URL for chicken cuts prices for the specific month and year."""
        # Get the last day of the month (using cache)
        last_day = self._get_last_day_of_month(year, month)
        
        params = {
            'destino': 'DFCDB',
            'del': '01',
            'al': str(last_day),
            'mes': str(month).zfill(2),
            'anio': str(year),
            'RegPag': '1000',
            'x': '35',
            'y': '20'
        }
        query_string = '&'.join([f"{k}={v}" for k, v in params.items()])
        return f"{self.base_url_cuts}?{query_string}"

    def _parse_table_whole(self, soup: BeautifulSoup) -> list:
        """Parse the HTML table and extract whole chicken price data."""
        data = []
        
        # Find all tables in the document
        tables = soup.find_all('table')
        
        # Compile regex patterns once for efficiency
        date_pattern = re.compile(r'\d{2}/\d{2}/\d{4}')
        
        rows = []
        for table in tables:
            table_rows = table.find_all('tr')
            if len(table_rows) > 5:  # Only consider tables with enough rows
                rows.extend(table_rows)
        
        for row in rows:
            cols = row.find_all('td')
            if not cols or len(cols) < 7:
                continue
            
            try:
                date_str = cols[0].text.strip()
                if not date_str or not date_pattern.search(date_str):
                    continue
                    
                price_str = cols[6].text.strip().replace('$', '').replace(',', '').strip()
                if not price_str or not any(c.isdigit() for c in price_str):
                    continue
                
                brand = cols[2].text.strip()
                if not brand:
                    continue
                    
                # Extract additional useful information if available
                presentation = cols[3].text.strip() if len(cols) > 3 else ""
                origin = cols[1].text.strip() if len(cols) > 1 else ""
                
                row_data = {
                    'date': date_str,
                    'brand': brand,
                    'presentation': presentation,
                    'origin': origin,
                    'price': price_str
                }
                data.append(row_data)
            except Exception as e:
                logging.debug(f"Error parsing row: {e}")
                continue
            
        return data
    
    def _extract_price(self, text: str) -> float:
        """Extract price from text, removing currency symbols and commas."""
        if not text or not isinstance(text, str):
            return None
        # Remove $ and commas, then convert to float
        price_str = text.replace('$', '').replace(',', '').strip()
        try:
            return float(price_str)
        except ValueError:
            return None

    def _parse_table_cuts(self, soup: BeautifulSoup) -> list:
        """Parse the HTML table and extract price data by cut type."""
        data = []
        
        # Find all tables in the document
        tables = soup.find_all('table')
        
        main_table = None
        # Look for tables with the expected structure
        for table in tables:
            rows = table.find_all('tr')
            if len(rows) > 5:  # Assuming at least a few rows including header
                main_table = table
                break
        
        if not main_table:
            logging.warning("Could not find suitable table in document")
            return data
            
        # Process rows from the main table
        rows = main_table.find_all('tr')
        
        # Find the heading rows that contain cut types
        heading_rows = []
        date_pattern = re.compile(r'\d{2}/\d{2}/\d{4}')
        
        # Optimize by compiling the search patterns once
        cut_pattern = re.compile(r'Pechuga|Pierna|Muslo|Retazo|Visceras')
        
        for i, row in enumerate(rows):
            # Look for row with column headers (Pechuga, Pierna/Muslo, etc.)
            if cut_pattern.search(row.text):
                heading_rows.append(i)
        
        # Process data rows
        current_date = None
        for i, row in enumerate(rows):
            # Skip heading rows
            if i in heading_rows:
                continue
                
            cols = row.find_all('td')
            if not cols:
                continue
            
            # Try to find date
            if len(cols) > 0 and date_pattern.search(cols[0].text):
                current_date = date_pattern.search(cols[0].text).group()
            
            # If we have a date and this looks like a data row (has enough columns)
            if current_date and len(cols) >= 12:
                try:
                    # Extract the average prices (in position 3, 6, 9, 12 for each section)
                    pechuga_price = self._extract_price(cols[2].text if len(cols) > 2 else None)
                    pierna_price = self._extract_price(cols[5].text if len(cols) > 5 else None)
                    retazo_price = self._extract_price(cols[8].text if len(cols) > 8 else None)
                    visceras_price = self._extract_price(cols[11].text if len(cols) > 11 else None)
                    
                    # Only add data if we have at least one valid price
                    if any(p is not None for p in [pechuga_price, pierna_price, retazo_price, visceras_price]):
                        row_data = {
                            'date': current_date,
                            'breast': pechuga_price,
                            'leg_thigh': pierna_price,
                            'offcut': retazo_price,
                            'giblets': visceras_price
                        }
                        data.append(row_data)
                except Exception as e:
                    logging.error(f"Error parsing row data: {e}")
            
        return data

    async def _fetch_page_async(self, session, url, headers, year, month, is_whole):
        """Fetch a page asynchronously."""
        for attempt in range(3):
            try:
                async with session.get(url, headers=headers, timeout=30, ssl=True) as response:
                    if response.status != 200:
                        logging.warning(f"Error status {response.status} for {month}/{year} (attempt {attempt + 1}/3)")
                        await asyncio.sleep(3 * (attempt + 1))
                        continue
                        
                    content = await response.text(encoding='latin1', errors='replace')
                    if not content or len(content) < 100:
                        logging.warning(f"Empty content for {month}/{year} (attempt {attempt + 1}/3)")
                        await asyncio.sleep(3 * (attempt + 1))
                        continue
                        
                    return content
            except Exception as e:
                logging.error(f"Error fetching page for {month}/{year} (attempt {attempt + 1}/3): {e}")
                await asyncio.sleep(3 * (attempt + 1))
        
        return None
    
    def scrape_month_whole(self, year: int, month: int, max_attempts: int = 3) -> pd.DataFrame:
        """Scrape whole chicken price data for a specific month and year."""
        url = self._build_url_whole(year, month)
        
        for attempt in range(max_attempts):
            try:
                logging.info(f"Requesting whole chicken data for {month}/{year}")
                response = self.session.get(url, headers=self.headers, timeout=30, verify=True)
                response.raise_for_status()
                
                # Check if the response is empty or contains an error page
                if not response.content or len(response.content) < 100:
                    logging.warning(f"Empty or invalid response for {month}/{year} (attempt {attempt + 1}/{max_attempts})")
                    time.sleep(3 * (attempt + 1)) 
                    continue
                    
                # Try different encodings to handle potential encoding issues
                content = None
                encodings = ['latin1', 'utf-8', 'cp1252']
                for encoding in encodings:
                    try:
                        content = response.content.decode(encoding)
                        break
                    except UnicodeDecodeError:
                        continue
                
                if content is None:
                    logging.warning(f"Failed to decode content for {month}/{year} with all encodings")
                    content = response.content.decode('latin1', errors='replace')
                
                soup = BeautifulSoup(content, 'html.parser')
                data = self._parse_table_whole(soup)
                
                if not data:
                    logging.warning(f"No data found for {month}/{year} (attempt {attempt + 1}/{max_attempts})")
                    time.sleep(3 * (attempt + 1))
                    continue
                    
                df = pd.DataFrame(data)
                
                # Process data efficiently
                try:
                    # Convert and validate date
                    df['date'] = pd.to_datetime(df['date'], format='%d/%m/%Y', errors='coerce')
                    df = df.dropna(subset=['date'])
                    
                    # Convert and validate price
                    df['price'] = pd.to_numeric(df['price'], errors='coerce')
                    df = df.dropna(subset=['price'])
                    
                    # Remove any rows with empty brands
                    df = df[df['brand'].str.strip().astype(bool)]
                    
                    # Sort by date
                    df = df.sort_values('date')
                except Exception as e:
                    logging.error(f"Error processing dataframe: {e}")
                    if attempt < max_attempts - 1:
                        time.sleep(3 * (attempt + 1))
                    continue
                
                return df
                
            except requests.RequestException as e:
                logging.error(f"Error fetching data for {month}/{year} (attempt {attempt + 1}/{max_attempts}): {e}")
                if attempt < max_attempts - 1:
                    time.sleep(3 * (attempt + 1))
                continue
            except Exception as e:
                logging.error(f"Unexpected error for {month}/{year} (attempt {attempt + 1}/{max_attempts}): {e}")
                if attempt < max_attempts - 1:
                    time.sleep(3 * (attempt + 1))
                continue
                
        return pd.DataFrame()
    
    def scrape_month_cuts(self, year: int, month: int, max_attempts: int = 3) -> pd.DataFrame:
        """Scrape chicken cuts price data for a specific month and year."""
        url = self._build_url_cuts(year, month)
        
        for attempt in range(max_attempts):
            try:
                logging.info(f"Requesting chicken cuts data for {month}/{year}")
                response = self.session.get(url, headers=self.headers, timeout=30, verify=True)
                response.raise_for_status()
                
                # Check if the response is empty or contains an error page
                if not response.content or len(response.content) < 100:
                    logging.warning(f"Empty or invalid response for {month}/{year} (attempt {attempt + 1}/{max_attempts})")
                    time.sleep(5 * (attempt + 1))
                    continue
                    
                # Try different encodings to handle potential encoding issues
                content = None
                encodings = ['latin1', 'utf-8', 'cp1252']
                for encoding in encodings:
                    try:
                        content = response.content.decode(encoding)
                        break
                    except UnicodeDecodeError:
                        continue
                
                if content is None:
                    logging.warning(f"Failed to decode content for {month}/{year} with all encodings")
                    content = response.content.decode('latin1', errors='replace')
                
                soup = BeautifulSoup(content, 'html.parser')
                data = self._parse_table_cuts(soup)
                
                if not data:
                    logging.warning(f"No data found for {month}/{year} (attempt {attempt + 1}/{max_attempts})")
                    time.sleep(5 * (attempt + 1))
                    continue
                    
                df = pd.DataFrame(data)
                
                # Convert and validate date
                df['date'] = pd.to_datetime(df['date'], format='%d/%m/%Y', errors='coerce')
                df = df.dropna(subset=['date'])
                
                # Ensure all columns are present
                for col in ['breast', 'leg_thigh', 'offcut', 'giblets']:
                    if col not in df.columns:
                        df[col] = None
                
                # Calculate whole chicken price based on weighted average of components
                # Breast: 40%, Leg/Thigh: 40%, Offcut: 15%, Giblets: 5%
                df['whole_chicken'] = (
                    0.4 * df['breast'].fillna(0) +
                    0.4 * df['leg_thigh'].fillna(0) +
                    0.15 * df['offcut'].fillna(0) +
                    0.05 * df['giblets'].fillna(0)
                )
                
                # Sort by date
                df = df.sort_values('date')
                
                return df
                
            except requests.RequestException as e:
                logging.error(f"Error fetching data for {month}/{year} (attempt {attempt + 1}/{max_attempts}): {e}")
                if attempt < max_attempts - 1:
                    time.sleep(5 * (attempt + 1))
                continue
            except Exception as e:
                logging.error(f"Unexpected error for {month}/{year} (attempt {attempt + 1}/{max_attempts}): {e}")
                if attempt < max_attempts - 1:
                    time.sleep(5 * (attempt + 1))
                continue
                
        return pd.DataFrame()

    def _scrape_year_month_whole(self, year_month):
        """Helper method to scrape a single year/month combination for whole chicken prices."""
        year, month = year_month
        temp_file = os.path.join(self.temp_dir_whole, f'chicken_prices_{year}_{month:02d}.csv')
        
        # Skip if we already have this month's data
        if os.path.exists(temp_file):
            try:
                month_df = pd.read_csv(temp_file)
                month_df['date'] = pd.to_datetime(month_df['date'])
                logging.info(f"Loaded existing whole chicken data for {month}/{year}")
                return month_df
            except Exception as e:
                logging.error(f"Error loading existing whole chicken data for {month}/{year}: {e}")
                os.remove(temp_file)  # Remove corrupted file
        
        # Scrape the data if we don't have it yet
        logging.info(f"Scraping whole chicken data for {month}/{year}")
        df = self.scrape_month_whole(year, month)
        
        if not df.empty:
            # Save individual month data
            df.to_csv(temp_file, index=False)
            logging.info(f"Saved whole chicken data for {month}/{year}")
            
            # Sleep a bit to avoid overwhelming the server
            time.sleep(1 + random.random())
            
            return df
        else:
            logging.error(f"Failed to collect whole chicken data for {month}/{year}")
            return pd.DataFrame()
    
    def _scrape_year_month_cuts(self, year_month):
        """Helper method to scrape a single year/month combination for chicken cuts prices."""
        year, month = year_month
        temp_file = os.path.join(self.temp_dir_cuts, f'chicken_prices_cuts_{year}_{month:02d}.csv')
        
        # Skip if we already have this month's data
        if os.path.exists(temp_file):
            try:
                month_df = pd.read_csv(temp_file)
                month_df['date'] = pd.to_datetime(month_df['date'])
                logging.info(f"Loaded existing chicken cuts data for {month}/{year}")
                return month_df
            except Exception as e:
                logging.error(f"Error loading existing chicken cuts data for {month}/{year}: {e}")
                os.remove(temp_file)  # Remove corrupted file
        
        # Scrape the data if we don't have it yet
        logging.info(f"Scraping chicken cuts data for {month}/{year}")
        df = self.scrape_month_cuts(year, month)
        
        if not df.empty:
            # Save individual month data
            df.to_csv(temp_file, index=False)
            logging.info(f"Saved chicken cuts data for {month}/{year}")
            
            # Sleep a bit to avoid overwhelming the server
            time.sleep(1 + random.random())
            
            return df
        else:
            logging.error(f"Failed to collect chicken cuts data for {month}/{year}")
            return pd.DataFrame()

    def scrape_period(self, start_year: int, start_month: int, end_year: int, end_month: int):
        """Scrape data for a specified period using parallel processing."""
        # Generate all year-month combinations to scrape
        year_month_combinations = []
        current_year = start_year
        current_month = start_month
        
        while current_year < end_year or (current_year == end_year and current_month <= end_month):
            year_month_combinations.append((current_year, current_month))
            current_month += 1
            if current_month > 12:
                current_month = 1
                current_year += 1
        
        logging.info(f"Preparing to scrape {len(year_month_combinations)} months of data")
        
        # Set up ThreadPoolExecutor to process months in parallel
        whole_chicken_results = []
        cuts_results = []
        
        # Process whole chicken data
        logging.info("Scraping whole chicken prices data...")
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {executor.submit(self._scrape_year_month_whole, ym): ym for ym in year_month_combinations}
            
            for future in concurrent.futures.as_completed(futures):
                ym = futures[future]
                try:
                    result_df = future.result()
                    if not result_df.empty:
                        whole_chicken_results.append(result_df)
                        logging.info(f"Completed whole chicken data for {ym[1]}/{ym[0]}")
                    else:
                        logging.warning(f"Empty whole chicken result for {ym[1]}/{ym[0]}")
                except Exception as e:
                    logging.error(f"Error processing whole chicken data for {ym[1]}/{ym[0]}: {e}")
        
        # Process chicken cuts data
        logging.info("Scraping chicken cuts prices data...")
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {executor.submit(self._scrape_year_month_cuts, ym): ym for ym in year_month_combinations}
            
            for future in concurrent.futures.as_completed(futures):
                ym = futures[future]
                try:
                    result_df = future.result()
                    if not result_df.empty:
                        cuts_results.append(result_df)
                        logging.info(f"Completed chicken cuts data for {ym[1]}/{ym[0]}")
                    else:
                        logging.warning(f"Empty chicken cuts result for {ym[1]}/{ym[0]}")
                except Exception as e:
                    logging.error(f"Error processing chicken cuts data for {ym[1]}/{ym[0]}: {e}")
        
        # Combine all results for whole chicken prices
        if whole_chicken_results:
            combined_whole_df = pd.concat(whole_chicken_results, ignore_index=True)
            combined_whole_df = combined_whole_df.drop_duplicates(['date', 'brand', 'origin']).sort_values('date')
            
            # Create standard date columns
            combined_whole_df['Year'] = combined_whole_df['date'].dt.year
            combined_whole_df['Month'] = combined_whole_df['date'].dt.month
            combined_whole_df['Day'] = combined_whole_df['date'].dt.day
            
            # Calculate monthly averages
            monthly_avg_whole = combined_whole_df.groupby(['Year', 'Month', 'brand']).agg(
                avg_price=('price', 'mean')
            ).reset_index()
            
            # Save final whole chicken data to CSV
            utils.save_dataset(combined_whole_df, "MX_CHICKEN_PRICES_DAILY.csv", index=False)
            utils.save_dataset(monthly_avg_whole, "MX_CHICKEN_PRICES_MONTHLY.csv", index=False)
            
            logging.info(f"Saved whole chicken prices data: {len(combined_whole_df)} daily records, {len(monthly_avg_whole)} monthly records")
        else:
            logging.warning("No whole chicken prices data was collected")
        
        # Combine all results for chicken cuts
        if cuts_results:
            combined_cuts_df = pd.concat(cuts_results, ignore_index=True)
            combined_cuts_df = combined_cuts_df.drop_duplicates('date').sort_values('date')
            
            # Create standard date columns
            combined_cuts_df['Year'] = combined_cuts_df['date'].dt.year
            combined_cuts_df['Month'] = combined_cuts_df['date'].dt.month
            combined_cuts_df['Day'] = combined_cuts_df['date'].dt.day
            
            # Calculate monthly averages
            monthly_avg_cuts = combined_cuts_df.groupby(['Year', 'Month']).agg(
                avg_breast=('breast', 'mean'),
                avg_leg_thigh=('leg_thigh', 'mean'),
                avg_offcut=('offcut', 'mean'),
                avg_giblets=('giblets', 'mean'),
                avg_whole_chicken=('whole_chicken', 'mean')
            ).reset_index()
            
            # Save final chicken cuts data to CSV
            utils.save_dataset(combined_cuts_df, "MX_CHICKEN_PRICES_BY_CUT_DAILY.csv", index=False)
            utils.save_dataset(monthly_avg_cuts, "MX_CHICKEN_PRICES_BY_CUT_MONTHLY.csv", index=False)
            
            logging.info(f"Saved chicken cuts prices data: {len(combined_cuts_df)} daily records, {len(monthly_avg_cuts)} monthly records")
        else:
            logging.warning("No chicken cuts prices data was collected")
        
        return {
            'whole_chicken': whole_chicken_results,
            'cuts': cuts_results
        }


def _prepare_compatibility_outputs(stats: dict) -> None:
    """Read freshly-written CSVs from DATASETS_DIR and record them to Offline.

    Four series are dual-written:
      - MX_CHICKEN_PRICES_DAILY       (dims: brand, presentation, origin)
      - MX_CHICKEN_PRICES_MONTHLY     (dims: brand)
      - MX_CHICKEN_PRICES_BY_CUT_DAILY
      - MX_CHICKEN_PRICES_BY_CUT_MONTHLY
    """
    datasets = Path(DATASETS_DIR)

    def _record(df: pd.DataFrame, series_id: str) -> None:
        if df.empty:
            logging.warning(f"[offline] Skipping empty dataframe for {series_id}")
            return
        result = record_series(df, series_id=series_id, run_id=stats["run_id"])
        stats["rows_written"] += result.rows_written
        stats["rows_added"] += result.rows_added
        stats["rows_revised"] += result.rows_revised
        logging.info(
            f"[offline] {series_id}: wrote {result.rows_written}, "
            f"added {result.rows_added}, revised {result.rows_revised}"
        )

    # Daily whole chicken: one row per (date, brand, presentation, origin)
    daily_path = datasets / "MX_CHICKEN_PRICES_DAILY.csv"
    if daily_path.exists():
        df = pd.read_csv(daily_path)
        df["date"] = pd.to_datetime(df["date"]).dt.date
        df["value"] = pd.to_numeric(df["price"], errors="coerce")
        df["dims"] = df.apply(
            lambda r: {
                "brand": str(r.get("brand")) if pd.notna(r.get("brand")) else None,
                "presentation": str(r.get("presentation")) if pd.notna(r.get("presentation")) else None,
                "origin": str(r.get("origin")) if pd.notna(r.get("origin")) else None,
            },
            axis=1,
        )
        df = df.dropna(subset=["value"])[["date", "value", "dims"]]
        _record(df, "MX_CHICKEN_PRICES_DAILY")

    # Monthly whole chicken: one row per (Year, Month, brand) -> date=first of month
    monthly_path = datasets / "MX_CHICKEN_PRICES_MONTHLY.csv"
    if monthly_path.exists():
        df = pd.read_csv(monthly_path)
        df["date"] = pd.to_datetime(
            dict(year=df["Year"], month=df["Month"], day=1)
        ).dt.date
        df["value"] = pd.to_numeric(df["avg_price"], errors="coerce")
        df["dims"] = df["brand"].map(lambda b: {"brand": str(b) if pd.notna(b) else None})
        df = df.dropna(subset=["value"])[["date", "value", "dims"]]
        _record(df, "MX_CHICKEN_PRICES_MONTHLY")

    # Daily cuts: each row has 5 metrics. Melt to long with dims.cut.
    cuts_daily_path = datasets / "MX_CHICKEN_PRICES_BY_CUT_DAILY.csv"
    if cuts_daily_path.exists():
        df = pd.read_csv(cuts_daily_path)
        df["date"] = pd.to_datetime(df["date"]).dt.date
        cut_cols = [c for c in ["breast", "leg_thigh", "offcut", "giblets", "whole_chicken"] if c in df.columns]
        long = df.melt(
            id_vars=["date"],
            value_vars=cut_cols,
            var_name="cut",
            value_name="value",
        )
        long["value"] = pd.to_numeric(long["value"], errors="coerce")
        long = long.dropna(subset=["value"])
        long["dims"] = long["cut"].map(lambda c: {"cut": c})
        long = long[["date", "value", "dims"]]
        _record(long, "MX_CHICKEN_PRICES_BY_CUT_DAILY")

    # Monthly cuts: avg_* columns aggregated by (Year, Month). Melt to long.
    cuts_monthly_path = datasets / "MX_CHICKEN_PRICES_BY_CUT_MONTHLY.csv"
    if cuts_monthly_path.exists():
        df = pd.read_csv(cuts_monthly_path)
        df["date"] = pd.to_datetime(
            dict(year=df["Year"], month=df["Month"], day=1)
        ).dt.date
        metric_map = {
            "avg_breast": "breast",
            "avg_leg_thigh": "leg_thigh",
            "avg_offcut": "offcut",
            "avg_giblets": "giblets",
            "avg_whole_chicken": "whole_chicken",
        }
        value_cols = [c for c in metric_map if c in df.columns]
        long = df.melt(
            id_vars=["date"],
            value_vars=value_cols,
            var_name="metric",
            value_name="value",
        )
        long["cut"] = long["metric"].map(metric_map)
        long["value"] = pd.to_numeric(long["value"], errors="coerce")
        long = long.dropna(subset=["value"])
        long["dims"] = long["cut"].map(lambda c: {"cut": c})
        long = long[["date", "value", "dims"]]
        _record(long, "MX_CHICKEN_PRICES_BY_CUT_MONTHLY")


def main():
    # Set up temp directories
    os.makedirs('temp', exist_ok=True)

    # Define period from January 2022 to current month
    current_date = datetime.now()
    end_year = current_date.year
    end_month = current_date.month
    start_year = 2022
    start_month = 1

    with track_run("mx_chicken_prices") as stats:
        # Create and run the scraper
        scraper = ChickenPriceScraper(max_workers=4)

        logging.info(f"Starting Mexico chicken prices extraction from {start_month}/{start_year} to {end_month}/{end_year}")

        try:
            scraper.scrape_period(start_year, start_month, end_year, end_month)
            logging.info("Mexico chicken prices extraction completed successfully")
            _prepare_compatibility_outputs(stats)
        except Exception as e:
            logging.error(f"Error during Mexico chicken prices extraction: {e}")
            raise


if __name__ == "__main__":
    main()
