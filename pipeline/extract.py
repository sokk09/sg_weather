import requests
import logging
import os
from config import ConfigLoader
import json
import argparse
import datetime
import time


class ExtractError(Exception):
    """Base exception for extraction errors."""


class ExtractAPIResponseError(ExtractError):
    """Raised when the API response shape is invalid."""


class ExtractHTTPError(ExtractError):
    """Raised when API response has an HTTP failure status."""


class ExtractRetriesExceededError(ExtractError):
    """Raised when transient API errors continue after all retries."""


# Configure the logger
logging.basicConfig(
    level=logging.DEBUG,  # Log everything from DEBUG level and above
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),  # Output to console
        logging.FileHandler('app.log')  # Also log to a file
    ]
)

logger = logging.getLogger()

def set_working_directory_to_script():
    # Get the directory of the current script
    script_dir = os.path.dirname(os.path.realpath(__file__))
    
    # Change the current working directory to the script's directory
    os.chdir(script_dir)
    logger.info(f"Working directory set to: {os.getcwd()}")

def get_yesterday_date():
    yesterday = datetime.datetime.now() - datetime.timedelta(days=1)
    return yesterday.strftime('%Y-%m-%d')  # Returns date in 'YYYY-MM-DD' form
    
class Extract:
    REQUEST_TIMEOUT_SECONDS = 15
    MAX_RETRIES = 3
    RETRY_BACKOFF_SECONDS = 1

    def __init__(self, pipeline_env_file, docker_env_file):
        self.config = ConfigLoader(pipeline_env_file, docker_env_file)

    def _request_with_retry(self, api_url, params):
        """
        Make an API request with retry and exponential backoff for transient errors.

        Retries are attempted for network exceptions and 5xx responses.
        """

        for attempt in range(1, self.MAX_RETRIES + 1):
            try:
                response = requests.get(api_url, params=params, timeout=self.REQUEST_TIMEOUT_SECONDS)

                # Retry only server-side errors
                if response.status_code >= 500:
                    raise ExtractHTTPError(
                        f"Server error status code {response.status_code} for params={params}"
                    )

                # Fail fast for non-retriable client errors
                if response.status_code >= 400:
                    raise ExtractHTTPError(
                        f"Client error status code {response.status_code} for params={params}"
                    )

                return response

            except (requests.exceptions.RequestException, ExtractHTTPError) as e:
                is_last_attempt = attempt == self.MAX_RETRIES
                should_retry = not isinstance(e, ExtractHTTPError) or "Server error" in str(e)

                if is_last_attempt or not should_retry:
                    if isinstance(e, ExtractHTTPError):
                        raise
                    raise ExtractRetriesExceededError(
                        f"API request failed after {self.MAX_RETRIES} attempts for params={params}: {e}"
                    )

                sleep_time = self.RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
                logger.warning(
                    "Request attempt %s/%s failed for params=%s: %s. Retrying in %ss",
                    attempt,
                    self.MAX_RETRIES,
                    params,
                    e,
                    sleep_time,
                )
                time.sleep(sleep_time)

        raise ExtractRetriesExceededError(f"API request failed for params={params}")

    def _validate_response_payload(self, data):
        """Validate required payload fields before processing."""
        if not isinstance(data, dict):
            raise ExtractAPIResponseError("API response is not a JSON object")

        if 'data' not in data or not isinstance(data['data'], dict):
            raise ExtractAPIResponseError("API response missing 'data' object")

        for field in ('stations', 'readings'):
            if field not in data['data'] or not isinstance(data['data'][field], list):
                raise ExtractAPIResponseError(f"API response missing '{field}' list")
        
    def fetch_data(self, date:str):
        """
        Extract data from API

        Args:
            date (str): Date of the data to extract in 'YYYY-MM-DD' format
            
        Raises:
            ValueError: If data is empty
            Exception: if fails to extract data from API
        
        Returns:
            tuple: A tuple of list (stations, readings) containing the extracted data
        
        """

        api_url = self.config.get('API_URL')

        readings = []
        stations = []

        pagination_token = None
        next_page = True
        count = 1
        try:
            while next_page:
                params = {
                    'date': date,
                    'paginationToken': pagination_token
                    }
                
                #call API for a specified date
                response = self._request_with_retry(api_url, params=params)
                data = response.json()
                self._validate_response_payload(data)

                logger.info(f"Data on page {str(count)} fetched successfully")

                stations.extend(data['data']['stations'])
                readings.extend(data['data']['readings'])

                if 'paginationToken' not in data['data']:
                    next_page = False

                else:
                    pagination_token = data['data']['paginationToken']
                
                count += 1
            
        except (requests.exceptions.RequestException, ExtractError, ValueError) as e:
            logger.error(f"An error occurred when calling the API: {e}")
            raise
        
        return stations, readings
    
    def save_raw_file(self, data:str, type:str, date:str):
        """
        Save extracted data to the server as json file

        Args:
            data (list): list containing the extracted data
            type (str): stations or readings
            date (str): Date of the extracted data in 'YYYY-MM-DD' format
            
        Raises:
            Exception: If data fail to save
        
        """
        raw_data_file_path = os.path.join(self.config.get('DATA_FILE_PATH'), 'raw')

        file_path = os.path.join(raw_data_file_path, type)

        if not os.path.exists(file_path):
            os.makedirs(file_path)

        try:
            with open(os.path.join(file_path, f"{date}.json"), 'w') as file:
                json.dump(data, file, indent=4)
            logger.info(f"Data saved to {os.path.join(file_path, f'{date}.json')}")
            
        except Exception as e:
            logger.error(f"Error saving data to file: {e}")
            

    def extract_and_process_data(self, date:str):
        """
        main function to extract and save the data

        Args:
            date (str): Date of the extracted data is 'YYYY-MM-DD' format
            
        Raises:
            ValueError: If data is empty
            Exceptions: Any other unexpected error
        
        """
        try:
            stations, readings = self.fetch_data(date)

            if stations is None:
                logger.error("No stations data found")
                raise ValueError("No stations data found")
            
            else:
                self.save_raw_file(stations, type='stations', date=date)
                logger.info("Raw stations data saved")

            if readings is None:
                logger.error("No readings data found")
                raise ValueError("No readings data found")

            
            else:
                self.save_raw_file(readings, type='readings', date=date)
                logger.info("Raw readings data saved")

            return True
            
        except ValueError as ve:
            # This block handles expected errors (e.g., missing data)
            logger.error(f"Data extraction error: {ve}")
            raise

        except Exception as e:
            # Catch any other unexpected errors
            logger.error(f"An unexpected error occurred during data extraction: {e}")
            raise
    

if __name__ == '__main__':
    set_working_directory_to_script()

    parser = argparse.ArgumentParser()
    parser.add_argument('-d', '--date', type=str, default=get_yesterday_date(), help='Date')

    args = parser.parse_args()

    process_date = args.date

    extract = Extract(pipeline_env_file='.env', docker_env_file='../docker/.env')
    data = extract.extract_and_process_data(process_date)
