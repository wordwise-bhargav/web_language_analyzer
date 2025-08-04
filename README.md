# Web Analyzer

A comprehensive web analysis tool that crawls websites, extracts content, and performs multi-language analysis. The tool uses parallel processing with Ray for high-performance crawling and supports both sitemap-based and traditional web crawling approaches.

## Features

- **Dual Crawling Strategy**: Automatically falls back from sitemap parsing to web crawling if needed
- **Multi-language Analysis**: Detects and analyzes content in 13+ languages including English, Hindi, Bengali, Telugu, and more
- **High Performance**: Uses Ray for distributed processing and async I/O for concurrent requests
- **Intelligent URL Filtering**: Automatically excludes assets, files, and non-content URLs
- **Comprehensive Output**: Generates detailed JSON reports with language statistics and page-level analysis
- **Adaptive Rate Control**: Automatically adjusts crawling speed based on server response

## Supported Languages

The tool can detect and analyze content in the following languages:
- English, Hindi, Bengali, Telugu, Marathi, Tamil, Urdu, Gujarati, Kannada, Malayalam, Odia, Punjabi, Assamese

## Installation

### Prerequisites

- Python 3.8 or higher
- Sufficient RAM for Ray processing (recommended: 4GB+)
- Internet connection for web crawling

### Dependencies

Install the required packages:

```bash
pip install ray requests beautifulsoup4 aiohttp jsonlines langdetect lxml tqdm
```

### Optional Dependencies

For better performance, install additional packages:

```bash
pip install uvloop  # For faster async I/O on Unix systems
```

## Project Structure

```
web-analyzer/
├── fetch_crawl_urls.py      # Web crawler implementation
├── fetch_sitemap_urls.py    # Sitemap parser and analyzer
├── sitemap_urls_crawler.py  # Async scraper for sitemap URLs
├── language_analyzer.py     # Multi-language content analysis
├── web_analyzer.py          # Main orchestration module
├── outputs/                 # Generated output files
│   ├── {brand}_sitemap_urls.json
│   ├── {brand}_crawled_urls.json
│   ├── {brand}_site_data.jsonl
│   ├── {brand}_errors.jsonl
│   └── {brand}_language_analysis.json
└── README.md
```

## File Descriptions

### Core Modules

#### `web_analyzer.py`
The main orchestration module that:
- Initializes Ray for distributed processing
- Coordinates between sitemap analysis and web crawling
- Manages output file generation
- Provides the primary interface for analysis

#### `fetch_sitemap_urls.py`
Sitemap parsing and analysis module that:
- Discovers sitemaps from robots.txt and common locations
- Handles gzipped sitemaps and sitemap indices
- Filters out non-webpage URLs (assets, files, etc.)
- Uses concurrent processing for multiple sitemaps

#### `fetch_crawl_urls.py`
Web crawler implementation featuring:
- Ray-based distributed crawling
- Async I/O for high-performance requests
- Intelligent URL normalization and deduplication
- Automatic fallback from async to sync crawling
- Real-time progress tracking

#### `sitemap_urls_crawler.py`
Specialized scraper for sitemap-discovered URLs that:
- Uses aiohttp for async HTTP requests
- Implements adaptive rate control
- Provides exponential backoff for failed requests
- Streams results to JSONL format

#### `language_analyzer.py`
Multi-language content analysis module that:
- Detects languages using statistical analysis
- Processes content in chunks for accuracy
- Generates word count and percentage statistics
- Uses Ray for parallel text processing

## Usage

### Basic Usage

```python
from web_analyzer import start_analysis

# Analyze a website
results = start_analysis(
    brand_name="Example Company",
    url="https://example.com",
    max_pages=1000  # Optional: limit crawling pages
)

print(results)
```

### Command Line Usage

```python
# Example script
import asyncio
from web_analyzer import start_analysis

if __name__ == "__main__":
    results = start_analysis(
        brand_name="My Website",
        url="https://mywebsite.com"
    )

    # Access results
    print(f"Total pages analyzed: {results.get('total_pages', 0)}")
    print(f"Total words: {results.get('total_words', 0)}")
    print("Language distribution:", results.get('overall_percentages', {}))
```

### Advanced Configuration

```python
# Custom configuration example
from fetch_sitemap_urls import SitemapAnalyzer
from sitemap_urls_crawler import RayAsyncScraper
import asyncio

# Configure sitemap analyzer
with SitemapAnalyzer(
    url="https://example.com",
    max_workers=10,    # Concurrent sitemap processing
    timeout=15         # Request timeout
) as analyzer:
    urls, success = analyzer.get_all_urls()

# Configure scraper
scraper = RayAsyncScraper(
    urls=list(urls),
    batch_size=30,      # URLs per batch
    max_actors=12,      # Maximum Ray actors
    throttle_threshold=0.10  # Error rate threshold
)

asyncio.run(scraper.scrape())
```

## Output Files

The tool generates several output files in the `outputs/` directory:

### 1. URL Lists
- `{brand}_sitemap_urls.json`: URLs discovered from sitemaps
- `{brand}_crawled_urls.json`: URLs discovered through crawling

### 2. Content Data
- `{brand}_site_data.jsonl`: Raw scraped content (JSONL format)
  ```json
  {"url": "https://example.com/page1", "content": "Page content..."}
  ```

### 3. Error Logs
- `{brand}_errors.jsonl`: Failed URLs and error details
  ```json
  {"url": "https://example.com/failed", "error": "Timeout", "exception_type": "TimeoutError"}
  ```

### 4. Language Analysis
- `{brand}_language_analysis.json`: Comprehensive language analysis
  ```json
  {
    "pages": [
      {
        "url": "https://example.com/page1",
        "total_words": 500,
        "languages": {"English": 450, "Hindi": 50},
        "percentages": {"English": 90.0, "Hindi": 10.0}
      }
    ],
    "summary": {
      "total_pages": 100,
      "total_words": 50000,
      "overall_language_counts": {"English": 45000, "Hindi": 5000},
      "overall_percentages": {"English": 90.0, "Hindi": 10.0}
    }
  }
  ```

## Configuration Options

### Crawling Limits
- `MAX_CONCURRENT_REQUESTS`: Maximum simultaneous requests (default: 50)
- `BATCH_SIZE`: URLs processed per batch (default: 100)
- `REQUEST_TIMEOUT`: HTTP request timeout in seconds (default: 10)

### File Filtering
The tool automatically excludes:
- Image files (.jpg, .png, .gif, etc.)
- Documents (.pdf, .doc, .xlsx, etc.)
- Assets (.css, .js, .woff, etc.)
- Media files (.mp4, .mp3, .webm, etc.)

### Language Detection
- Chunk size: 300 words per analysis chunk
- Supported languages: 13 major languages
- Confidence threshold: Automatic based on statistical analysis

## Performance Optimization

### System Requirements
- **CPU**: Multi-core recommended (Ray utilizes all available cores)
- **Memory**: 4GB+ RAM for large sites
- **Network**: Stable internet connection

### Tuning Parameters
```python
# High-performance configuration
MAX_CONCURRENT_REQUESTS = 100  # Increase for faster crawling
BATCH_SIZE = 200              # Larger batches for efficiency
max_workers = 20              # More concurrent sitemap processing
```

### Ray Configuration
```python
import ray

# Initialize with custom resources
ray.init(
    num_cpus=8,           # Limit CPU usage
    object_store_memory=2_000_000_000  # 2GB object store
)
```

## Error Handling

The tool includes comprehensive error handling:

- **Network errors**: Automatic retry with exponential backoff
- **Parsing errors**: Graceful degradation and fallback methods
- **Memory management**: Streaming processing for large datasets
- **Rate limiting**: Adaptive throttling based on server response

## Troubleshooting

### Common Issues

1. **Ray initialization errors**
   ```bash
   # Kill existing Ray processes
   ray stop --force
   ```

2. **Memory issues with large sites**
   ```python
   # Reduce batch size and concurrent requests
   BATCH_SIZE = 50
   MAX_CONCURRENT_REQUESTS = 25
   ```

3. **Timeout errors**
   ```python
   # Increase timeout values
   REQUEST_TIMEOUT = 30
   ```

### Debug Mode
Enable verbose logging:
```python
import logging
logging.basicConfig(level=logging.DEBUG)
```

## Acknowledgments

- Ray framework for distributed computing
- Beautiful Soup for HTML parsing
- langdetect for language detection
- aiohttp for async HTTP requests
